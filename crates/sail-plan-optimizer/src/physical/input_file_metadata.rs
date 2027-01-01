// SPDX-License-Identifier: Apache-2.0

use alloc::vec::Vec;

use sail_plan_core::error::{PlanError, PlanResult};
use sail_plan_core::graph::{
    Aggregate, Attribute, CaseExpression, ColumnReference, Cooperative, DataType, Deferred,
    Expression, ExpressionId, ExpressionKind, ExpressionProperties, Field, Filter, Generate, Join,
    JoinKind, JoinPartitionMode, JoinStrategy, MonotonicId, Origin, PlanGraph, Project, Relation,
    RelationId, RelationKind, RelationSchema, Repartition, RepartitionKind, Scan, ScanRead,
    ScanStatistics, SeededRandom, SelectItem, SetOpKind, SetOperation, Sort, SortOrderExpression,
    SparkPartitionId, SubqueryAlias, TypedValue, UnaryOperator, Value, WindowItem, WindowRelation,
};
use sail_plan_core::rewrite::{
    ExpressionRewriter, RelationRewriter, require_mapped_relation, rewrite_expression,
    rewrite_relations,
};
use sail_plan_macro::rule;

use crate::logical::helpers::{
    bytes_ends_with, expr_contains_input_file_metadata, find_function_primitive_name,
    is_input_file_metadata_primitive, make_resolved_column, rebuild_analyzed_expression,
    remap_relation_children,
};

#[derive(Clone, Copy, PartialEq, Eq)]
enum MetaKind {
    Name,
    BlockStart,
    BlockLength,
}

#[derive(Clone)]
struct MetaRequest {
    kind: MetaKind,
    expr: ExpressionId,
    field: Field,
}

/// Marks file scans with `wrap_input_file_metadata = true` whenever the plan references any
/// input file metadata function (`input_file_name`, `input_file_block_start`,
/// `input_file_block_length`), clearing exact statistics and output ordering so file boundaries
/// are respected.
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
    ),
    preserves(),
)]
pub struct WrapInputFileMetadataSource;

impl WrapInputFileMetadataSource {
    fn run(&self, graph: PlanGraph) -> PlanResult<PlanGraph> {
        if !plan_references_input_file_metadata(&graph) {
            return Ok(graph);
        }
        let mut rewriter = WrapInputFileMetadataRewriter;
        rewrite_relations(graph, &mut rewriter)
    }
}

struct WrapInputFileMetadataRewriter;

impl RelationRewriter for WrapInputFileMetadataRewriter {
    fn rewrite(
        &mut self,
        graph: &mut PlanGraph,
        id: RelationId,
        relation: Relation,
        mapped: &[Option<RelationId>],
    ) -> PlanResult<RelationId> {
        let origin = relation.origin;
        if let RelationKind::Scan(scan) = &relation.kind
            && let Deferred::Ready(read) = &scan.read
            && read.is_file_scan
            && !read.wrap_input_file_metadata
        {
            return graph.add_relation_detached(Relation {
                kind: RelationKind::Scan(Scan {
                    site: scan.site,
                    source: scan.source.clone(),
                    snapshot: scan.snapshot.clone(),
                    read: Deferred::Ready(ScanRead {
                        projection: read.projection.clone(),
                        pushed_filters: read.pushed_filters.clone(),
                        partition_count: read.partition_count,
                        limit: read.limit,
                        statistics: ScanStatistics::unknown(),
                        is_file_scan: read.is_file_scan,
                        wrap_input_file_metadata: true,
                        optimize_row_group_partitions: false,
                        supports_limit_pushdown: read.supports_limit_pushdown,
                        output_ordering: Vec::new(),
                    }),
                }),
                schema: relation.schema,
                origin,
            });
        }
        remap_relation_children(graph, id, relation, mapped)
    }
}

/// Pushes input file metadata references down through non-shuffling and file-context-preserving
/// operators before distribution enforcement so file-scoped metadata is evaluated directly above
/// the file scan.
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
    ),
    preserves(),
)]
pub struct PushDownInputFileMetadata;

impl PushDownInputFileMetadata {
    fn run(&self, graph: PlanGraph) -> PlanResult<PlanGraph> {
        if !plan_references_input_file_metadata(&graph) {
            return Ok(graph);
        }
        let mut rewriter = PushDownInputFileMetadataRewriter;
        rewrite_relations(graph, &mut rewriter)
    }
}

struct PushDownInputFileMetadataRewriter;

impl RelationRewriter for PushDownInputFileMetadataRewriter {
    fn rewrite(
        &mut self,
        graph: &mut PlanGraph,
        id: RelationId,
        relation: Relation,
        mapped: &[Option<RelationId>],
    ) -> PlanResult<RelationId> {
        let origin = relation.origin;
        match relation.kind {
            RelationKind::Project(project) => {
                let mapped_input = require_mapped_relation(mapped, project.input, origin)?;
                let reqs = collect_select_item_meta_requests(graph, project.items.as_slice());
                if reqs.is_empty() || is_direct_scan_relation(graph, mapped_input) {
                    return graph.add_relation_detached(Relation {
                        kind: RelationKind::Project(Project {
                            input: mapped_input,
                            items: project.items,
                        }),
                        schema: relation.schema,
                        origin,
                    });
                }
                let fuel = graph.relations().len();
                let (new_input, pushed_attrs) =
                    push_meta_into_subtree(graph, mapped_input, reqs.as_slice(), origin, fuel)?;
                let pairs = pair_meta_kinds_with_attrs(reqs.as_slice(), pushed_attrs.as_slice());
                let new_items = replace_meta_in_select_items(
                    graph,
                    project.items.as_slice(),
                    pairs.as_slice(),
                )?;
                graph.add_relation_detached(Relation {
                    kind: RelationKind::Project(Project {
                        input: new_input,
                        items: new_items,
                    }),
                    schema: relation.schema,
                    origin,
                })
            }
            RelationKind::Filter(filter) => {
                let mapped_input = require_mapped_relation(mapped, filter.input, origin)?;
                let reqs = collect_expr_meta_requests(graph, filter.predicate);
                if reqs.is_empty() {
                    return graph.add_relation_detached(Relation {
                        kind: RelationKind::Filter(Filter {
                            input: mapped_input,
                            predicate: filter.predicate,
                        }),
                        schema: relation.schema,
                        origin,
                    });
                }
                let fuel = graph.relations().len();
                let (new_input, pushed_attrs) =
                    push_meta_into_subtree(graph, mapped_input, reqs.as_slice(), origin, fuel)?;
                let pairs = pair_meta_kinds_with_attrs(reqs.as_slice(), pushed_attrs.as_slice());
                let new_pred = replace_meta_in_expr(graph, filter.predicate, pairs.as_slice())?;
                let new_input_schema = graph.require_relation_schema(new_input, origin)?.clone();
                let filtered = graph.add_relation_detached(Relation {
                    kind: RelationKind::Filter(Filter {
                        input: new_input,
                        predicate: new_pred,
                    }),
                    schema: Deferred::Ready(new_input_schema),
                    origin,
                })?;
                project_back_to_original_schema(graph, filtered, &relation.schema, origin)
            }
            RelationKind::Sort(sort) => {
                let mapped_input = require_mapped_relation(mapped, sort.input, origin)?;
                let reqs = collect_sort_order_meta_requests(graph, sort.order.as_slice());
                if reqs.is_empty() {
                    return graph.add_relation_detached(Relation {
                        kind: RelationKind::Sort(Sort {
                            input: mapped_input,
                            order: sort.order,
                            is_global: sort.is_global,
                            fetch: sort.fetch,
                        }),
                        schema: relation.schema,
                        origin,
                    });
                }
                let fuel = graph.relations().len();
                let (new_input, pushed_attrs) =
                    push_meta_into_subtree(graph, mapped_input, reqs.as_slice(), origin, fuel)?;
                let pairs = pair_meta_kinds_with_attrs(reqs.as_slice(), pushed_attrs.as_slice());
                let new_order =
                    replace_meta_in_sort_orders(graph, sort.order.as_slice(), pairs.as_slice())?;
                let new_input_schema = graph.require_relation_schema(new_input, origin)?.clone();
                let sorted = graph.add_relation_detached(Relation {
                    kind: RelationKind::Sort(Sort {
                        input: new_input,
                        order: new_order,
                        is_global: sort.is_global,
                        fetch: sort.fetch,
                    }),
                    schema: Deferred::Ready(new_input_schema),
                    origin,
                })?;
                project_back_to_original_schema(graph, sorted, &relation.schema, origin)
            }
            RelationKind::Window(window) => {
                let mapped_input = require_mapped_relation(mapped, window.input, origin)?;
                let reqs = collect_window_meta_requests(graph, window.items.as_slice());
                if reqs.is_empty() {
                    return graph.add_relation_detached(Relation {
                        kind: RelationKind::Window(WindowRelation {
                            input: mapped_input,
                            items: window.items,
                        }),
                        schema: relation.schema,
                        origin,
                    });
                }
                let fuel = graph.relations().len();
                let (new_input, pushed_attrs) =
                    push_meta_into_subtree(graph, mapped_input, reqs.as_slice(), origin, fuel)?;
                let pairs = pair_meta_kinds_with_attrs(reqs.as_slice(), pushed_attrs.as_slice());
                let new_items =
                    replace_meta_in_window_items(graph, window.items.as_slice(), pairs.as_slice())?;
                let new_win_schema = build_window_appended_schema(
                    graph,
                    new_input,
                    &relation.schema,
                    window.items.len(),
                    origin,
                )?;
                let win_rel = graph.add_relation_detached(Relation {
                    kind: RelationKind::Window(WindowRelation {
                        input: new_input,
                        items: new_items,
                    }),
                    schema: new_win_schema,
                    origin,
                })?;
                project_back_to_original_schema(graph, win_rel, &relation.schema, origin)
            }
            RelationKind::Aggregate(agg) => {
                let mapped_input = require_mapped_relation(mapped, agg.input, origin)?;
                let reqs = collect_aggregate_meta_requests(graph, &agg);
                if reqs.is_empty() {
                    return graph.add_relation_detached(Relation {
                        kind: RelationKind::Aggregate(Aggregate {
                            input: mapped_input,
                            ..agg
                        }),
                        schema: relation.schema,
                        origin,
                    });
                }
                let fuel = graph.relations().len();
                let (new_input, pushed_attrs) =
                    push_meta_into_subtree(graph, mapped_input, reqs.as_slice(), origin, fuel)?;
                let pairs = pair_meta_kinds_with_attrs(reqs.as_slice(), pushed_attrs.as_slice());
                let new_grouping =
                    replace_meta_in_expr_list(graph, agg.grouping.as_slice(), pairs.as_slice())?;
                let new_aggs =
                    replace_meta_in_expr_list(graph, agg.aggregates.as_slice(), pairs.as_slice())?;
                let new_having = match agg.having {
                    Some(h) => Some(replace_meta_in_expr(graph, h, pairs.as_slice())?),
                    None => None,
                };
                graph.add_relation_detached(Relation {
                    kind: RelationKind::Aggregate(Aggregate {
                        input: new_input,
                        grouping: new_grouping,
                        aggregates: new_aggs,
                        aggregate_aliases: agg.aggregate_aliases,
                        having: new_having,
                        with_grouping_expressions: agg.with_grouping_expressions,
                        mode: agg.mode,
                        limit: agg.limit,
                        slot_mapping: agg.slot_mapping,
                    }),
                    schema: relation.schema,
                    origin,
                })
            }
            RelationKind::Repartition(rep) => {
                let mapped_input = require_mapped_relation(mapped, rep.input, origin)?;
                let reqs = collect_repartition_meta_requests(graph, &rep.kind);
                if reqs.is_empty() {
                    return graph.add_relation_detached(Relation {
                        kind: RelationKind::Repartition(Repartition {
                            input: mapped_input,
                            kind: rep.kind,
                            num_partitions: rep.num_partitions,
                        }),
                        schema: relation.schema,
                        origin,
                    });
                }
                let fuel = graph.relations().len();
                let (new_input, pushed_attrs) =
                    push_meta_into_subtree(graph, mapped_input, reqs.as_slice(), origin, fuel)?;
                let pairs = pair_meta_kinds_with_attrs(reqs.as_slice(), pushed_attrs.as_slice());
                let new_kind = replace_meta_in_repartition_kind(graph, rep.kind, pairs.as_slice())?;
                let new_input_schema = graph.require_relation_schema(new_input, origin)?.clone();
                let rep_rel = graph.add_relation_detached(Relation {
                    kind: RelationKind::Repartition(Repartition {
                        input: new_input,
                        kind: new_kind,
                        num_partitions: rep.num_partitions,
                    }),
                    schema: Deferred::Ready(new_input_schema),
                    origin,
                })?;
                project_back_to_original_schema(graph, rep_rel, &relation.schema, origin)
            }
            RelationKind::Generate(generate) => {
                let mapped_input = require_mapped_relation(mapped, generate.input, origin)?;
                let reqs = collect_expr_meta_requests(graph, generate.generator);
                if reqs.is_empty() {
                    return graph.add_relation_detached(Relation {
                        kind: RelationKind::Generate(Generate {
                            input: mapped_input,
                            ..generate
                        }),
                        schema: relation.schema,
                        origin,
                    });
                }
                let fuel = graph.relations().len();
                let (new_input, pushed_attrs) =
                    push_meta_into_subtree(graph, mapped_input, reqs.as_slice(), origin, fuel)?;
                let pairs = pair_meta_kinds_with_attrs(reqs.as_slice(), pushed_attrs.as_slice());
                let new_gen = replace_meta_in_expr(graph, generate.generator, pairs.as_slice())?;
                let new_gen_schema = build_appended_trailing_schema(
                    graph,
                    new_input,
                    &relation.schema,
                    generate.column_names.len(),
                    origin,
                )?;
                let gen_rel = graph.add_relation_detached(Relation {
                    kind: RelationKind::Generate(Generate {
                        input: new_input,
                        generator: new_gen,
                        ..generate
                    }),
                    schema: new_gen_schema,
                    origin,
                })?;
                project_back_to_original_schema(graph, gen_rel, &relation.schema, origin)
            }
            RelationKind::Join(ref join) => {
                if let Deferred::Ready(ref cond) = join.condition {
                    let mut has_meta = match cond.filter {
                        Some(f) => expr_contains_input_file_metadata(graph, f),
                        None => false,
                    };
                    let mut k = 0usize;
                    while !has_meta && k < cond.equi_keys.len() {
                        if expr_contains_input_file_metadata(graph, cond.equi_keys[k].left)
                            || expr_contains_input_file_metadata(graph, cond.equi_keys[k].right)
                        {
                            has_meta = true;
                        }
                        k += 1;
                    }
                    if has_meta {
                        return Err(PlanError::InvalidPredicate { origin });
                    }
                }
                remap_relation_children(graph, id, relation, mapped)
            }
            _ => remap_relation_children(graph, id, relation, mapped),
        }
    }
}

fn is_direct_scan_relation(graph: &PlanGraph, id: RelationId) -> bool {
    match graph.relation(id) {
        Some(rel) => matches!(rel.kind, RelationKind::Scan(_)),
        None => false,
    }
}

fn meta_kind_for_expr(graph: &PlanGraph, id: ExpressionId) -> Option<MetaKind> {
    let prim = find_function_primitive_name(graph, id)?;
    if !is_input_file_metadata_primitive(prim) {
        return None;
    }
    if bytes_ends_with(prim.as_bytes(), b"input_file_name") {
        Some(MetaKind::Name)
    } else if bytes_ends_with(prim.as_bytes(), b"input_file_block_start") {
        Some(MetaKind::BlockStart)
    } else {
        Some(MetaKind::BlockLength)
    }
}

fn meta_kind_eq(a: MetaKind, b: MetaKind) -> bool {
    matches!(
        (a, b),
        (MetaKind::Name, MetaKind::Name)
            | (MetaKind::BlockStart, MetaKind::BlockStart)
            | (MetaKind::BlockLength, MetaKind::BlockLength)
    )
}

fn has_meta_kind_at(reqs: &[MetaRequest], kind: MetaKind, idx: usize) -> bool {
    if idx >= reqs.len() {
        false
    } else if meta_kind_eq(reqs[idx].kind, kind) {
        true
    } else {
        has_meta_kind_at(reqs, kind, idx + 1)
    }
}

fn has_meta_kind(reqs: &[MetaRequest], kind: MetaKind) -> bool {
    has_meta_kind_at(reqs, kind, 0)
}

fn collect_meta_requests_rec(
    graph: &PlanGraph,
    expr_id: ExpressionId,
    fuel: usize,
    out: &mut Vec<MetaRequest>,
) {
    if fuel == 0 {
        return;
    }
    if let Some(kind) = meta_kind_for_expr(graph, expr_id) {
        if !has_meta_kind(out.as_slice(), kind)
            && let Some(field) = graph.expression_field(expr_id).cloned()
        {
            out.push(MetaRequest {
                kind,
                expr: expr_id,
                field,
            });
        }
        return;
    }
    let Some(expr) = graph.expression(expr_id) else {
        return;
    };
    let mut children = Vec::new();
    expr.push_children(&mut children);
    collect_meta_requests_slice(graph, children.as_slice(), 0, fuel - 1, out);
}

fn collect_meta_requests_slice(
    graph: &PlanGraph,
    exprs: &[ExpressionId],
    idx: usize,
    fuel: usize,
    out: &mut Vec<MetaRequest>,
) {
    if idx >= exprs.len() {
        return;
    }
    collect_meta_requests_rec(graph, exprs[idx], fuel, out);
    collect_meta_requests_slice(graph, exprs, idx + 1, fuel, out);
}

fn collect_expr_meta_requests(graph: &PlanGraph, expr_id: ExpressionId) -> Vec<MetaRequest> {
    let mut out = Vec::new();
    if expr_contains_input_file_metadata(graph, expr_id) {
        collect_meta_requests_rec(graph, expr_id, graph.expressions().len(), &mut out);
    }
    out
}

fn select_item_expression(item: &SelectItem) -> Option<ExpressionId> {
    match item {
        SelectItem::Expression { expression, .. } => Some(*expression),
        _ => None,
    }
}

fn collect_select_item_meta_requests(graph: &PlanGraph, items: &[SelectItem]) -> Vec<MetaRequest> {
    let mut out = Vec::new();
    let fuel = graph.expressions().len();
    let mut i = 0usize;
    while i < items.len() {
        if let Some(expr_id) = select_item_expression(&items[i])
            && expr_contains_input_file_metadata(graph, expr_id)
        {
            collect_meta_requests_rec(graph, expr_id, fuel, &mut out);
        }
        i += 1;
    }
    out
}

fn collect_sort_order_meta_requests(
    graph: &PlanGraph,
    orders: &[SortOrderExpression],
) -> Vec<MetaRequest> {
    let mut out = Vec::new();
    let fuel = graph.expressions().len();
    let mut i = 0usize;
    while i < orders.len() {
        if expr_contains_input_file_metadata(graph, orders[i].expression) {
            collect_meta_requests_rec(graph, orders[i].expression, fuel, &mut out);
        }
        i += 1;
    }
    out
}

fn collect_window_meta_requests(graph: &PlanGraph, items: &[WindowItem]) -> Vec<MetaRequest> {
    let mut out = Vec::new();
    let fuel = graph.expressions().len();
    let mut i = 0usize;
    while i < items.len() {
        if expr_contains_input_file_metadata(graph, items[i].expression) {
            collect_meta_requests_rec(graph, items[i].expression, fuel, &mut out);
        }
        i += 1;
    }
    out
}

fn collect_aggregate_meta_requests(graph: &PlanGraph, agg: &Aggregate) -> Vec<MetaRequest> {
    let mut out = Vec::new();
    let fuel = graph.expressions().len();
    let mut i = 0usize;
    while i < agg.grouping.len() {
        if expr_contains_input_file_metadata(graph, agg.grouping[i]) {
            collect_meta_requests_rec(graph, agg.grouping[i], fuel, &mut out);
        }
        i += 1;
    }
    let mut j = 0usize;
    while j < agg.aggregates.len() {
        if expr_contains_input_file_metadata(graph, agg.aggregates[j]) {
            collect_meta_requests_rec(graph, agg.aggregates[j], fuel, &mut out);
        }
        j += 1;
    }
    if let Some(h) = agg.having
        && expr_contains_input_file_metadata(graph, h)
    {
        collect_meta_requests_rec(graph, h, fuel, &mut out);
    }
    out
}

fn collect_repartition_meta_requests(
    graph: &PlanGraph,
    kind: &RepartitionKind,
) -> Vec<MetaRequest> {
    let mut out = Vec::new();
    let fuel = graph.expressions().len();
    match kind {
        RepartitionKind::Hash(keys) | RepartitionKind::KeyDistribution(keys) => {
            let mut i = 0usize;
            while i < keys.len() {
                if expr_contains_input_file_metadata(graph, keys[i]) {
                    collect_meta_requests_rec(graph, keys[i], fuel, &mut out);
                }
                i += 1;
            }
        }
        RepartitionKind::OptimizerHash { keys, .. } => {
            let mut i = 0usize;
            while i < keys.len() {
                if expr_contains_input_file_metadata(graph, keys[i]) {
                    collect_meta_requests_rec(graph, keys[i], fuel, &mut out);
                }
                i += 1;
            }
        }
        RepartitionKind::Range { order } | RepartitionKind::SortPreservingMerge { order, .. } => {
            let mut i = 0usize;
            while i < order.len() {
                if expr_contains_input_file_metadata(graph, order[i].expression) {
                    collect_meta_requests_rec(graph, order[i].expression, fuel, &mut out);
                }
                i += 1;
            }
        }
        _ => {}
    }
    out
}

fn pair_meta_kinds_with_attrs(
    reqs: &[MetaRequest],
    attrs: &[Attribute],
) -> Vec<(MetaKind, Attribute)> {
    let mut out = Vec::with_capacity(reqs.len());
    let mut i = 0usize;
    while i < reqs.len() && i < attrs.len() {
        out.push((reqs[i].kind, attrs[i].clone()));
        i += 1;
    }
    out
}

fn push_meta_passthrough_items(
    graph: &mut PlanGraph,
    attributes: &[Attribute],
    origin: Origin,
    items: &mut Vec<SelectItem>,
    attrs: &mut Vec<Attribute>,
) -> PlanResult<()> {
    let mut i = 0usize;
    while i < attributes.len() {
        let a = &attributes[i];
        let col = make_resolved_column(graph, a, origin)?;
        items.push(SelectItem::Expression {
            expression: col,
            alias: Some(a.field.name),
            metadata: None,
        });
        attrs.push(a.clone());
        i += 1;
    }
    Ok(())
}

fn push_meta_request_items(
    graph: &mut PlanGraph,
    reqs: &[MetaRequest],
    use_fallback: bool,
    origin: Origin,
    items: &mut Vec<SelectItem>,
    attrs: &mut Vec<Attribute>,
    pushed: &mut Vec<Attribute>,
) -> PlanResult<()> {
    let mut r = 0usize;
    while r < reqs.len() {
        let req = &reqs[r];
        let attr_id = graph.allocate_attribute_id()?;
        let new_attr = Attribute {
            id: attr_id,
            field: req.field.clone(),
        };
        let meta_expr = if use_fallback {
            make_fallback_meta_expr(graph, req.kind, &req.field, origin)?
        } else {
            req.expr
        };
        items.push(SelectItem::Expression {
            expression: meta_expr,
            alias: Some(req.field.name),
            metadata: None,
        });
        attrs.push(new_attr.clone());
        pushed.push(new_attr);
        r += 1;
    }
    Ok(())
}

fn wrap_with_meta_projection(
    graph: &mut PlanGraph,
    target: RelationId,
    reqs: &[MetaRequest],
    use_fallback: bool,
    origin: Origin,
) -> PlanResult<(RelationId, Vec<Attribute>)> {
    let base_schema = graph.require_relation_schema(target, origin)?.clone();
    let mut items = Vec::with_capacity(base_schema.attributes.len() + reqs.len());
    let mut attrs = Vec::with_capacity(base_schema.attributes.len() + reqs.len());
    let mut pushed = Vec::with_capacity(reqs.len());

    push_meta_passthrough_items(
        graph,
        base_schema.attributes.as_slice(),
        origin,
        &mut items,
        &mut attrs,
    )?;
    push_meta_request_items(
        graph,
        reqs,
        use_fallback,
        origin,
        &mut items,
        &mut attrs,
        &mut pushed,
    )?;

    let proj = graph.add_relation_detached(Relation {
        kind: RelationKind::Project(Project {
            input: target,
            items,
        }),
        schema: Deferred::Ready(RelationSchema::new(attrs)),
        origin,
    })?;
    Ok((proj, pushed))
}

fn make_fallback_meta_expr(
    graph: &mut PlanGraph,
    kind: MetaKind,
    field: &Field,
    origin: Origin,
) -> PlanResult<ExpressionId> {
    let val = match kind {
        MetaKind::Name => {
            let empty = graph.intern_symbol("")?;
            Value::Utf8(empty)
        }
        MetaKind::BlockStart | MetaKind::BlockLength => Value::Int64(-1),
    };
    let val_id = graph.add_value(val)?;
    graph.add_expression(Expression {
        kind: ExpressionKind::Literal(TypedValue {
            data_type: field.data_type,
            value: Some(val_id),
        }),
        field: Deferred::Ready(field.clone()),
        properties: Deferred::Ready(ExpressionProperties::constant_total()),
        origin,
    })
}

fn append_passthrough_meta_items(
    graph: &mut PlanGraph,
    items: &[SelectItem],
    base_attrs: &[Attribute],
    pushed_attrs: &[Attribute],
    origin: Origin,
) -> PlanResult<(Vec<SelectItem>, Vec<Attribute>)> {
    let mut new_items = Vec::with_capacity(items.len() + pushed_attrs.len());
    let mut new_attrs = Vec::with_capacity(base_attrs.len() + pushed_attrs.len());
    let mut i = 0usize;
    while i < items.len() {
        new_items.push(items[i].clone());
        i += 1;
    }
    let mut j = 0usize;
    while j < base_attrs.len() {
        new_attrs.push(base_attrs[j].clone());
        j += 1;
    }
    let mut k = 0usize;
    while k < pushed_attrs.len() {
        let a = &pushed_attrs[k];
        let col = make_resolved_column(graph, a, origin)?;
        new_items.push(SelectItem::Expression {
            expression: col,
            alias: Some(a.field.name),
            metadata: None,
        });
        new_attrs.push(a.clone());
        k += 1;
    }
    Ok((new_items, new_attrs))
}

fn allocate_union_meta_attrs(
    graph: &mut PlanGraph,
    reqs: &[MetaRequest],
) -> PlanResult<Vec<Attribute>> {
    let mut out = Vec::with_capacity(reqs.len());
    let mut i = 0usize;
    while i < reqs.len() {
        let id = graph.allocate_attribute_id()?;
        out.push(Attribute {
            id,
            field: reqs[i].field.clone(),
        });
        i += 1;
    }
    Ok(out)
}

fn push_meta_into_subtree(
    graph: &mut PlanGraph,
    target: RelationId,
    reqs: &[MetaRequest],
    origin: Origin,
    fuel: usize,
) -> PlanResult<(RelationId, Vec<Attribute>)> {
    if fuel == 0 {
        return wrap_with_meta_projection(graph, target, reqs, false, origin);
    }
    let next_fuel = fuel - 1;
    let Some(rel) = graph.relation(target).cloned() else {
        return wrap_with_meta_projection(graph, target, reqs, true, origin);
    };
    let rel_origin = rel.origin;
    match rel.kind {
        RelationKind::Scan(ref scan) => {
            let is_file = match &scan.read {
                Deferred::Ready(read) => read.is_file_scan,
                Deferred::Pending(_) => false,
            };
            wrap_with_meta_projection(graph, target, reqs, !is_file, origin)
        }
        RelationKind::Empty(_)
        | RelationKind::Values(_)
        | RelationKind::Range(_)
        | RelationKind::LocalRelation(_)
        | RelationKind::Aggregate(_)
        | RelationKind::Distinct(_)
        | RelationKind::Sort(_)
        | RelationKind::Limit(_)
        | RelationKind::LocalLimit(_)
        | RelationKind::Tail(_)
        | RelationKind::Sample(_)
        | RelationKind::Window(_)
        | RelationKind::PartitionedTopK(_) => {
            wrap_with_meta_projection(graph, target, reqs, true, origin)
        }
        RelationKind::Filter(filter) => {
            let (new_in, attrs) =
                push_meta_into_subtree(graph, filter.input, reqs, origin, next_fuel)?;
            let new_schema = graph.require_relation_schema(new_in, origin)?.clone();
            let rebuilt = graph.add_relation_detached(Relation {
                kind: RelationKind::Filter(Filter {
                    input: new_in,
                    predicate: filter.predicate,
                }),
                schema: Deferred::Ready(new_schema),
                origin: rel_origin,
            })?;
            Ok((rebuilt, attrs))
        }
        RelationKind::Repartition(rep) => {
            if matches!(rep.kind, RepartitionKind::Coalesce) {
                let (new_in, attrs) =
                    push_meta_into_subtree(graph, rep.input, reqs, origin, next_fuel)?;
                let new_schema = graph.require_relation_schema(new_in, origin)?.clone();
                let rebuilt = graph.add_relation_detached(Relation {
                    kind: RelationKind::Repartition(Repartition {
                        input: new_in,
                        kind: rep.kind,
                        num_partitions: rep.num_partitions,
                    }),
                    schema: Deferred::Ready(new_schema),
                    origin: rel_origin,
                })?;
                Ok((rebuilt, attrs))
            } else {
                wrap_with_meta_projection(graph, target, reqs, true, origin)
            }
        }
        RelationKind::Generate(generate) => {
            let (new_in, attrs) =
                push_meta_into_subtree(graph, generate.input, reqs, origin, next_fuel)?;
            let trailing = generate.column_names.len();
            let new_schema =
                build_appended_trailing_schema(graph, new_in, &rel.schema, trailing, origin)?;
            let rebuilt = graph.add_relation_detached(Relation {
                kind: RelationKind::Generate(Generate {
                    input: new_in,
                    ..generate
                }),
                schema: new_schema,
                origin: rel_origin,
            })?;
            Ok((rebuilt, attrs))
        }
        RelationKind::SubqueryAlias(alias) => {
            let (new_in, attrs) =
                push_meta_into_subtree(graph, alias.input, reqs, origin, next_fuel)?;
            let new_schema = graph.require_relation_schema(new_in, origin)?.clone();
            let rebuilt = graph.add_relation_detached(Relation {
                kind: RelationKind::SubqueryAlias(SubqueryAlias {
                    input: new_in,
                    ..alias
                }),
                schema: Deferred::Ready(new_schema),
                origin: rel_origin,
            })?;
            Ok((rebuilt, attrs))
        }
        RelationKind::Cooperative(coop) => {
            let (new_in, attrs) =
                push_meta_into_subtree(graph, coop.input, reqs, origin, next_fuel)?;
            let new_schema = graph.require_relation_schema(new_in, origin)?.clone();
            let rebuilt = graph.add_relation_detached(Relation {
                kind: RelationKind::Cooperative(Cooperative { input: new_in }),
                schema: Deferred::Ready(new_schema),
                origin: rel_origin,
            })?;
            Ok((rebuilt, attrs))
        }
        RelationKind::MonotonicId(node) => {
            let (new_in, attrs) =
                push_meta_into_subtree(graph, node.input, reqs, origin, next_fuel)?;
            let new_schema = build_appended_trailing_schema(graph, new_in, &rel.schema, 1, origin)?;
            let rebuilt = graph.add_relation_detached(Relation {
                kind: RelationKind::MonotonicId(MonotonicId {
                    input: new_in,
                    column_name: node.column_name,
                }),
                schema: new_schema,
                origin: rel_origin,
            })?;
            Ok((rebuilt, attrs))
        }
        RelationKind::SparkPartitionId(node) => {
            let (new_in, attrs) =
                push_meta_into_subtree(graph, node.input, reqs, origin, next_fuel)?;
            let new_schema = build_appended_trailing_schema(graph, new_in, &rel.schema, 1, origin)?;
            let rebuilt = graph.add_relation_detached(Relation {
                kind: RelationKind::SparkPartitionId(SparkPartitionId {
                    input: new_in,
                    column_name: node.column_name,
                }),
                schema: new_schema,
                origin: rel_origin,
            })?;
            Ok((rebuilt, attrs))
        }
        RelationKind::SeededRandom(node) => {
            let (new_in, attrs) =
                push_meta_into_subtree(graph, node.input, reqs, origin, next_fuel)?;
            let new_schema = build_appended_trailing_schema(
                graph,
                new_in,
                &rel.schema,
                node.columns.len(),
                origin,
            )?;
            let rebuilt = graph.add_relation_detached(Relation {
                kind: RelationKind::SeededRandom(SeededRandom {
                    input: new_in,
                    columns: node.columns.clone(),
                }),
                schema: new_schema,
                origin: rel_origin,
            })?;
            Ok((rebuilt, attrs))
        }
        RelationKind::Project(project) => {
            if is_direct_file_scan_input(graph, project.input) {
                let base_schema = match &rel.schema {
                    Deferred::Ready(s) => s.clone(),
                    Deferred::Pending(_) => {
                        return wrap_with_meta_projection(graph, target, reqs, false, origin);
                    }
                };
                let mut new_items = project.items.clone();
                let mut new_attrs = base_schema.attributes.clone();
                let mut pushed = Vec::with_capacity(reqs.len());
                let mut r = 0usize;
                while r < reqs.len() {
                    let req = &reqs[r];
                    let existing = find_existing_meta_attr(
                        graph,
                        project.items.as_slice(),
                        base_schema.attributes.as_slice(),
                        req.kind,
                    );
                    if let Some(attr) = existing {
                        pushed.push(attr);
                    } else {
                        let attr_id = graph.allocate_attribute_id()?;
                        let new_attr = Attribute {
                            id: attr_id,
                            field: req.field.clone(),
                        };
                        new_items.push(SelectItem::Expression {
                            expression: req.expr,
                            alias: Some(req.field.name),
                            metadata: None,
                        });
                        new_attrs.push(new_attr.clone());
                        pushed.push(new_attr);
                    }
                    r += 1;
                }
                let rebuilt = graph.add_relation_detached(Relation {
                    kind: RelationKind::Project(Project {
                        input: project.input,
                        items: new_items,
                    }),
                    schema: Deferred::Ready(RelationSchema {
                        attributes: new_attrs,
                        metadata: base_schema.metadata,
                    }),
                    origin: rel_origin,
                })?;
                return Ok((rebuilt, pushed));
            }
            let (new_in, attrs) =
                push_meta_into_subtree(graph, project.input, reqs, origin, next_fuel)?;
            let base_schema = match &rel.schema {
                Deferred::Ready(s) => s.clone(),
                Deferred::Pending(_) => {
                    return wrap_with_meta_projection(graph, target, reqs, false, origin);
                }
            };
            let (new_items, new_attrs) = append_passthrough_meta_items(
                graph,
                project.items.as_slice(),
                base_schema.attributes.as_slice(),
                attrs.as_slice(),
                origin,
            )?;
            let rebuilt = graph.add_relation_detached(Relation {
                kind: RelationKind::Project(Project {
                    input: new_in,
                    items: new_items,
                }),
                schema: Deferred::Ready(RelationSchema {
                    attributes: new_attrs,
                    metadata: base_schema.metadata,
                }),
                origin: rel_origin,
            })?;
            Ok((rebuilt, attrs))
        }
        RelationKind::SetOperation(op) if matches!(op.kind, SetOpKind::Union) && op.is_all => {
            let (new_left, _left_attrs) =
                push_meta_into_subtree(graph, op.left, reqs, origin, next_fuel)?;
            let (new_right, _right_attrs) =
                push_meta_into_subtree(graph, op.right, reqs, origin, next_fuel)?;
            let base_schema = match &rel.schema {
                Deferred::Ready(s) => s.clone(),
                Deferred::Pending(_) => {
                    return wrap_with_meta_projection(graph, target, reqs, false, origin);
                }
            };
            let union_meta = allocate_union_meta_attrs(graph, reqs)?;
            let mut out_attrs = base_schema.attributes;
            let mut i = 0usize;
            while i < union_meta.len() {
                out_attrs.push(union_meta[i].clone());
                i += 1;
            }
            let rebuilt = graph.add_relation_detached(Relation {
                kind: RelationKind::SetOperation(SetOperation {
                    left: new_left,
                    right: new_right,
                    kind: op.kind,
                    is_all: op.is_all,
                    by_name: op.by_name,
                    allow_missing_columns: op.allow_missing_columns,
                }),
                schema: Deferred::Ready(RelationSchema {
                    attributes: out_attrs,
                    metadata: base_schema.metadata,
                }),
                origin: rel_origin,
            })?;
            Ok((rebuilt, union_meta))
        }
        RelationKind::Join(join) if join.join_data_type.is_none() => {
            let left_file = subtree_has_file_scan_context(graph, join.left);
            let right_file = subtree_has_file_scan_context(graph, join.right);
            if left_file && right_file {
                return Err(PlanError::MultiSourcesUnsupported { origin });
            }
            if join_has_embedded_projection(&join) {
                return wrap_with_meta_projection(graph, target, reqs, true, origin);
            }
            let push_right = match &join.strategy {
                Deferred::Ready(JoinStrategy::Hash {
                    mode: JoinPartitionMode::CollectLeft,
                    ..
                }) => {
                    right_file
                        && matches!(
                            join.kind,
                            JoinKind::Inner
                                | JoinKind::RightOuter
                                | JoinKind::RightSemi
                                | JoinKind::RightAnti
                        )
                }
                Deferred::Ready(JoinStrategy::Cross) => right_file,
                Deferred::Ready(
                    JoinStrategy::Hash { .. }
                    | JoinStrategy::SortMerge
                    | JoinStrategy::NestedLoop { .. },
                ) => false,
                Deferred::Pending(_) => match join.kind {
                    JoinKind::RightSemi | JoinKind::RightAnti | JoinKind::RightMark => right_file,
                    JoinKind::Inner | JoinKind::Cross | JoinKind::RightOuter => right_file,
                    JoinKind::LeftSemi
                    | JoinKind::LeftAnti
                    | JoinKind::LeftMark
                    | JoinKind::LeftOuter
                    | JoinKind::FullOuter => false,
                },
            };
            if push_right {
                let (new_right, attrs) =
                    push_meta_into_subtree(graph, join.right, reqs, origin, next_fuel)?;
                let new_schema = rebuild_join_meta_schema(
                    graph,
                    join.kind,
                    join.left,
                    new_right,
                    &rel.schema,
                    origin,
                )?;
                let rebuilt = graph.add_relation_detached(Relation {
                    kind: RelationKind::Join(Join {
                        left: join.left,
                        right: new_right,
                        kind: join.kind,
                        condition: join.condition,
                        join_data_type: join.join_data_type,
                        strategy: join.strategy,
                    }),
                    schema: new_schema,
                    origin: rel_origin,
                })?;
                return Ok((rebuilt, attrs));
            }
            let push_full_right = matches!(join.kind, JoinKind::FullOuter)
                && right_file
                && matches!(
                    &join.strategy,
                    Deferred::Ready(JoinStrategy::NestedLoop { .. }) | Deferred::Pending(_)
                );
            if push_full_right {
                let (new_right, attrs) =
                    push_meta_into_subtree(graph, join.right, reqs, origin, next_fuel)?;
                let new_schema = rebuild_join_meta_schema(
                    graph,
                    join.kind,
                    join.left,
                    new_right,
                    &rel.schema,
                    origin,
                )?;
                let rebuilt = graph.add_relation_detached(Relation {
                    kind: RelationKind::Join(Join {
                        left: join.left,
                        right: new_right,
                        kind: join.kind,
                        condition: join.condition,
                        join_data_type: join.join_data_type,
                        strategy: join.strategy,
                    }),
                    schema: new_schema,
                    origin: rel_origin,
                })?;
                return wrap_nullable_meta_with_fallback(
                    graph,
                    rebuilt,
                    reqs,
                    attrs.as_slice(),
                    origin,
                );
            }
            wrap_with_meta_projection(graph, target, reqs, true, origin)
        }
        _ => wrap_with_meta_projection(graph, target, reqs, true, origin),
    }
}

#[expect(clippy::too_many_arguments)]
fn push_guarded_meta_items(
    graph: &mut PlanGraph,
    trailing_attrs: &[Attribute],
    reqs: &[MetaRequest],
    bool_dt: sail_plan_core::graph::DataTypeId,
    is_not_null_sym: sail_plan_core::graph::SymbolId,
    origin: Origin,
    items: &mut Vec<SelectItem>,
    out_attrs: &mut Vec<Attribute>,
    guarded_attrs: &mut Vec<Attribute>,
) -> PlanResult<()> {
    let mut r = 0usize;
    while r < trailing_attrs.len() && r < reqs.len() {
        let nullable_attr = &trailing_attrs[r];
        let col = make_resolved_column(graph, nullable_attr, origin)?;
        let is_not_null = graph.add_expression(Expression {
            kind: ExpressionKind::Unary {
                operator: UnaryOperator::IsNotNull,
                expression: col,
            },
            field: Deferred::Ready(Field {
                name: is_not_null_sym,
                data_type: bool_dt,
                nullable: false,
                metadata: sail_plan_core::graph::Metadata {
                    entries: Vec::new(),
                },
            }),
            properties: Deferred::Ready(ExpressionProperties::pure_total()),
            origin,
        })?;
        let fallback = make_fallback_meta_expr(graph, reqs[r].kind, &reqs[r].field, origin)?;
        let guarded = graph.add_expression(Expression {
            kind: ExpressionKind::Case(CaseExpression {
                operand: None,
                when_then: alloc::vec![(is_not_null, col)],
                else_expression: Some(fallback),
            }),
            field: Deferred::Ready(reqs[r].field.clone()),
            properties: Deferred::Ready(ExpressionProperties::pure_total()),
            origin,
        })?;
        let new_id = graph.allocate_attribute_id()?;
        let new_attr = Attribute {
            id: new_id,
            field: reqs[r].field.clone(),
        };
        items.push(SelectItem::Expression {
            expression: guarded,
            alias: Some(reqs[r].field.name),
            metadata: None,
        });
        out_attrs.push(new_attr.clone());
        guarded_attrs.push(new_attr);
        r += 1;
    }
    Ok(())
}

fn wrap_nullable_meta_with_fallback(
    graph: &mut PlanGraph,
    join_rel: RelationId,
    reqs: &[MetaRequest],
    pushed_attrs: &[Attribute],
    origin: Origin,
) -> PlanResult<(RelationId, Vec<Attribute>)> {
    let join_schema = graph.require_relation_schema(join_rel, origin)?.clone();
    let total = join_schema.attributes.len();
    let meta_count = pushed_attrs.len();
    let prefix_len = total.saturating_sub(meta_count);
    let mut items = Vec::with_capacity(total);
    let mut out_attrs = Vec::with_capacity(total);
    let mut guarded_attrs = Vec::with_capacity(meta_count);

    push_meta_passthrough_items(
        graph,
        &join_schema.attributes[..prefix_len],
        origin,
        &mut items,
        &mut out_attrs,
    )?;

    let bool_dt = graph.add_data_type(DataType::Boolean)?;
    let is_not_null_sym = graph.intern_symbol("is_not_null")?;
    push_guarded_meta_items(
        graph,
        &join_schema.attributes[prefix_len..],
        reqs,
        bool_dt,
        is_not_null_sym,
        origin,
        &mut items,
        &mut out_attrs,
        &mut guarded_attrs,
    )?;

    let proj = graph.add_relation_detached(Relation {
        kind: RelationKind::Project(Project {
            input: join_rel,
            items,
        }),
        schema: Deferred::Ready(RelationSchema {
            attributes: out_attrs,
            metadata: join_schema.metadata,
        }),
        origin,
    })?;
    Ok((proj, guarded_attrs))
}

fn join_has_embedded_projection(join: &Join) -> bool {
    matches!(
        join.strategy,
        Deferred::Ready(
            sail_plan_core::graph::JoinStrategy::Hash {
                projection: Some(_),
                ..
            } | sail_plan_core::graph::JoinStrategy::NestedLoop {
                projection: Some(_),
            }
        )
    )
}

fn append_attrs_nullability(out: &mut Vec<Attribute>, attrs: &[Attribute], force_nullable: bool) {
    let mut i = 0usize;
    while i < attrs.len() {
        let a = &attrs[i];
        out.push(Attribute {
            id: a.id,
            field: Field {
                name: a.field.name,
                data_type: a.field.data_type,
                nullable: a.field.nullable || force_nullable,
                metadata: a.field.metadata.clone(),
            },
        });
        i += 1;
    }
}

fn append_last_attr(out: &mut Vec<Attribute>, attrs: &[Attribute]) {
    if !attrs.is_empty() {
        out.push(attrs[attrs.len() - 1].clone());
    }
}

fn rebuild_join_meta_schema(
    graph: &PlanGraph,
    kind: JoinKind,
    left: RelationId,
    right: RelationId,
    old_schema: &Deferred<RelationSchema>,
    origin: Origin,
) -> PlanResult<Deferred<RelationSchema>> {
    let Deferred::Ready(old) = old_schema else {
        return Ok(Deferred::pending());
    };
    let ls = graph.require_relation_schema(left, origin)?;
    let rs = graph.require_relation_schema(right, origin)?;
    let mut attrs = Vec::new();
    match kind {
        JoinKind::LeftSemi | JoinKind::LeftAnti => {
            append_attrs_nullability(&mut attrs, ls.attributes.as_slice(), false);
        }
        JoinKind::RightSemi | JoinKind::RightAnti => {
            append_attrs_nullability(&mut attrs, rs.attributes.as_slice(), false);
        }
        JoinKind::LeftMark => {
            append_attrs_nullability(&mut attrs, ls.attributes.as_slice(), false);
            append_last_attr(&mut attrs, old.attributes.as_slice());
        }
        JoinKind::RightMark => {
            append_attrs_nullability(&mut attrs, rs.attributes.as_slice(), false);
            append_last_attr(&mut attrs, old.attributes.as_slice());
        }
        _ => {
            let l_null = matches!(kind, JoinKind::RightOuter | JoinKind::FullOuter);
            let r_null = matches!(kind, JoinKind::LeftOuter | JoinKind::FullOuter);
            append_attrs_nullability(&mut attrs, ls.attributes.as_slice(), l_null);
            append_attrs_nullability(&mut attrs, rs.attributes.as_slice(), r_null);
        }
    }
    Ok(Deferred::Ready(RelationSchema {
        attributes: attrs,
        metadata: old.metadata.clone(),
    }))
}

fn build_appended_trailing_schema(
    graph: &PlanGraph,
    new_input: RelationId,
    old_schema: &Deferred<RelationSchema>,
    trailing_count: usize,
    origin: Origin,
) -> PlanResult<Deferred<RelationSchema>> {
    let Deferred::Ready(old) = old_schema else {
        return Ok(Deferred::pending());
    };
    let child_schema = graph.require_relation_schema(new_input, origin)?;
    let mut attrs = child_schema.attributes.clone();
    let start = old.attributes.len().saturating_sub(trailing_count);
    let mut i = start;
    while i < old.attributes.len() {
        attrs.push(old.attributes[i].clone());
        i += 1;
    }
    Ok(Deferred::Ready(RelationSchema {
        attributes: attrs,
        metadata: old.metadata.clone(),
    }))
}

fn build_window_appended_schema(
    graph: &PlanGraph,
    new_input: RelationId,
    old_schema: &Deferred<RelationSchema>,
    window_item_count: usize,
    origin: Origin,
) -> PlanResult<Deferred<RelationSchema>> {
    build_appended_trailing_schema(graph, new_input, old_schema, window_item_count, origin)
}

fn project_back_to_original_schema(
    graph: &mut PlanGraph,
    input: RelationId,
    target_schema: &Deferred<RelationSchema>,
    origin: Origin,
) -> PlanResult<RelationId> {
    let Deferred::Ready(schema) = target_schema else {
        return Ok(input);
    };
    let mut items = Vec::with_capacity(schema.attributes.len());
    let mut i = 0usize;
    while i < schema.attributes.len() {
        let a = &schema.attributes[i];
        let col = make_resolved_column(graph, a, origin)?;
        items.push(SelectItem::Expression {
            expression: col,
            alias: Some(a.field.name),
            metadata: None,
        });
        i += 1;
    }
    graph.add_relation_detached(Relation {
        kind: RelationKind::Project(Project { input, items }),
        schema: Deferred::Ready(schema.clone()),
        origin,
    })
}

struct ReplaceMetaExprRewriter<'a> {
    pairs: &'a [(MetaKind, Attribute)],
}

fn lookup_meta_attr_at(
    pairs: &[(MetaKind, Attribute)],
    kind: MetaKind,
    idx: usize,
) -> Option<Attribute> {
    if idx >= pairs.len() {
        None
    } else if meta_kind_eq(pairs[idx].0, kind) {
        Some(pairs[idx].1.clone())
    } else {
        lookup_meta_attr_at(pairs, kind, idx + 1)
    }
}

fn lookup_meta_attr(pairs: &[(MetaKind, Attribute)], kind: MetaKind) -> Option<Attribute> {
    lookup_meta_attr_at(pairs, kind, 0)
}

impl ExpressionRewriter for ReplaceMetaExprRewriter<'_> {
    fn rewrite(
        &mut self,
        graph: &mut PlanGraph,
        id: ExpressionId,
        expression: Expression,
        mapped: &[Option<ExpressionId>],
    ) -> PlanResult<ExpressionId> {
        let origin = expression.origin;
        if let Some(kind) = meta_kind_for_expr(graph, id)
            && let Some(attr) = lookup_meta_attr(self.pairs, kind)
        {
            return graph.add_expression(Expression {
                kind: ExpressionKind::Column(ColumnReference::Resolved(attr.id)),
                field: expression.field,
                properties: Deferred::Ready(ExpressionProperties::pure_total()),
                origin,
            });
        }
        rebuild_analyzed_expression(graph, expression, mapped)
    }
}

fn replace_meta_in_expr(
    graph: &mut PlanGraph,
    expr_id: ExpressionId,
    pairs: &[(MetaKind, Attribute)],
) -> PlanResult<ExpressionId> {
    let mut rewriter = ReplaceMetaExprRewriter { pairs };
    rewrite_expression(graph, expr_id, false, &mut rewriter)
}

fn replace_meta_in_expr_list(
    graph: &mut PlanGraph,
    exprs: &[ExpressionId],
    pairs: &[(MetaKind, Attribute)],
) -> PlanResult<Vec<ExpressionId>> {
    let mut out = Vec::with_capacity(exprs.len());
    let mut i = 0usize;
    while i < exprs.len() {
        out.push(replace_meta_in_expr(graph, exprs[i], pairs)?);
        i += 1;
    }
    Ok(out)
}

fn replace_meta_in_select_items(
    graph: &mut PlanGraph,
    items: &[SelectItem],
    pairs: &[(MetaKind, Attribute)],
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
                let rewritten = replace_meta_in_expr(graph, *expression, pairs)?;
                out.push(SelectItem::Expression {
                    expression: rewritten,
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

fn replace_meta_in_sort_orders(
    graph: &mut PlanGraph,
    orders: &[SortOrderExpression],
    pairs: &[(MetaKind, Attribute)],
) -> PlanResult<Vec<SortOrderExpression>> {
    let mut out = Vec::with_capacity(orders.len());
    let mut i = 0usize;
    while i < orders.len() {
        let rewritten = replace_meta_in_expr(graph, orders[i].expression, pairs)?;
        out.push(SortOrderExpression {
            expression: rewritten,
            ..orders[i]
        });
        i += 1;
    }
    Ok(out)
}

fn replace_meta_in_window_items(
    graph: &mut PlanGraph,
    items: &[WindowItem],
    pairs: &[(MetaKind, Attribute)],
) -> PlanResult<Vec<WindowItem>> {
    let mut out = Vec::with_capacity(items.len());
    let mut i = 0usize;
    while i < items.len() {
        let rewritten = replace_meta_in_expr(graph, items[i].expression, pairs)?;
        out.push(WindowItem {
            expression: rewritten,
            alias: items[i].alias,
        });
        i += 1;
    }
    Ok(out)
}

fn replace_meta_in_repartition_kind(
    graph: &mut PlanGraph,
    kind: RepartitionKind,
    pairs: &[(MetaKind, Attribute)],
) -> PlanResult<RepartitionKind> {
    match kind {
        RepartitionKind::Hash(keys) => Ok(RepartitionKind::Hash(replace_meta_in_expr_list(
            graph,
            keys.as_slice(),
            pairs,
        )?)),
        RepartitionKind::KeyDistribution(keys) => Ok(RepartitionKind::KeyDistribution(
            replace_meta_in_expr_list(graph, keys.as_slice(), pairs)?,
        )),
        RepartitionKind::OptimizerHash {
            keys,
            preserve_order,
        } => Ok(RepartitionKind::OptimizerHash {
            keys: replace_meta_in_expr_list(graph, keys.as_slice(), pairs)?,
            preserve_order,
        }),
        RepartitionKind::Range { order } => Ok(RepartitionKind::Range {
            order: replace_meta_in_sort_orders(graph, order.as_slice(), pairs)?,
        }),
        RepartitionKind::SortPreservingMerge { order, fetch } => {
            Ok(RepartitionKind::SortPreservingMerge {
                order: replace_meta_in_sort_orders(graph, order.as_slice(), pairs)?,
                fetch,
            })
        }
        other => Ok(other),
    }
}

/// Rewrites any remaining input file metadata calls whose input subtree cannot originate from a
/// file scan (e.g. `Values`, `Empty`, `Range`, `LocalRelation`, `Aggregate`, or `SetOperation`
/// of non-file inputs) to Spark fallback literals (`""` for `input_file_name`, `-1i64` for
/// block start/length).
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
pub struct RewriteInputFileMetadataFallback;

impl RewriteInputFileMetadataFallback {
    fn run(&self, graph: PlanGraph) -> PlanResult<PlanGraph> {
        if !plan_references_input_file_metadata(&graph) {
            return Ok(graph);
        }
        let mut rewriter = RewriteMetadataFallbackRewriter;
        rewrite_relations(graph, &mut rewriter)
    }
}

struct RewriteMetadataFallbackRewriter;

impl RelationRewriter for RewriteMetadataFallbackRewriter {
    fn rewrite(
        &mut self,
        graph: &mut PlanGraph,
        id: RelationId,
        relation: Relation,
        mapped: &[Option<RelationId>],
    ) -> PlanResult<RelationId> {
        let origin = relation.origin;
        match relation.kind {
            RelationKind::Project(project) => {
                let mapped_input = require_mapped_relation(mapped, project.input, origin)?;
                if is_direct_file_scan_input(graph, mapped_input) {
                    return graph.add_relation_detached(Relation {
                        kind: RelationKind::Project(Project {
                            input: mapped_input,
                            items: project.items,
                        }),
                        schema: relation.schema,
                        origin,
                    });
                }
                let new_items = rewrite_fallback_select_items(graph, project.items.as_slice())?;
                graph.add_relation_detached(Relation {
                    kind: RelationKind::Project(Project {
                        input: mapped_input,
                        items: new_items,
                    }),
                    schema: relation.schema,
                    origin,
                })
            }
            RelationKind::Filter(filter) => {
                let mapped_input = require_mapped_relation(mapped, filter.input, origin)?;
                if is_direct_file_scan_input(graph, mapped_input) {
                    return graph.add_relation_detached(Relation {
                        kind: RelationKind::Filter(Filter {
                            input: mapped_input,
                            predicate: filter.predicate,
                        }),
                        schema: relation.schema,
                        origin,
                    });
                }
                let mut expr_rewriter = FallbackMetadataExprRewriter;
                let predicate =
                    rewrite_expression(graph, filter.predicate, false, &mut expr_rewriter)?;
                graph.add_relation_detached(Relation {
                    kind: RelationKind::Filter(Filter {
                        input: mapped_input,
                        predicate,
                    }),
                    schema: relation.schema,
                    origin,
                })
            }
            _ => remap_relation_children(graph, id, relation, mapped),
        }
    }
}

fn rewrite_fallback_select_items(
    graph: &mut PlanGraph,
    items: &[SelectItem],
) -> PlanResult<Vec<SelectItem>> {
    let mut new_items = Vec::with_capacity(items.len());
    let mut expr_rewriter = FallbackMetadataExprRewriter;
    let mut i = 0usize;
    while i < items.len() {
        match &items[i] {
            SelectItem::Expression {
                expression,
                alias,
                metadata,
            } => {
                let rewritten = rewrite_expression(graph, *expression, false, &mut expr_rewriter)?;
                new_items.push(SelectItem::Expression {
                    expression: rewritten,
                    alias: *alias,
                    metadata: metadata.clone(),
                });
            }
            other => new_items.push(other.clone()),
        }
        i += 1;
    }
    Ok(new_items)
}

struct FallbackMetadataExprRewriter;

impl ExpressionRewriter for FallbackMetadataExprRewriter {
    fn rewrite(
        &mut self,
        graph: &mut PlanGraph,
        id: ExpressionId,
        expression: Expression,
        mapped: &[Option<ExpressionId>],
    ) -> PlanResult<ExpressionId> {
        let origin = expression.origin;
        if let Some(prim) = find_function_primitive_name(graph, id)
            && is_input_file_metadata_primitive(prim)
        {
            let is_name = bytes_ends_with(prim.as_bytes(), b"input_file_name");
            let fallback_val = if is_name {
                let empty_sym = graph.intern_symbol("")?;
                Value::Utf8(empty_sym)
            } else {
                Value::Int64(-1)
            };
            let target_dt = match &expression.field {
                Deferred::Ready(f) => f.data_type,
                Deferred::Pending(_) => {
                    if is_name {
                        graph.add_data_type(DataType::Utf8)?
                    } else {
                        graph.add_data_type(DataType::Int64)?
                    }
                }
            };
            let val_id = graph.add_value(fallback_val)?;
            return graph.add_expression(Expression {
                kind: ExpressionKind::Literal(TypedValue {
                    data_type: target_dt,
                    value: Some(val_id),
                }),
                field: expression.field,
                properties: expression.properties,
                origin,
            });
        }
        rebuild_analyzed_expression(graph, expression, mapped)
    }
}

fn relation_references_input_file_metadata(graph: &PlanGraph, idx: usize) -> bool {
    let mut exprs = Vec::new();
    graph.relations()[idx]
        .kind
        .push_root_expressions(&mut exprs);
    let mut found = false;
    let mut e = 0usize;
    while !found && e < exprs.len() {
        found = expr_contains_input_file_metadata(graph, exprs[e]);
        e += 1;
    }
    found
}

fn plan_references_input_file_metadata(graph: &PlanGraph) -> bool {
    let reachable = graph.reachable_relations();
    let len = graph.relations().len();
    let mut found = false;
    let mut i = 0usize;
    while !found && i < len {
        let is_reach = i < reachable.len() && reachable[i];
        if is_reach {
            found = relation_references_input_file_metadata(graph, i);
        }
        i += 1;
    }
    found
}

fn is_direct_file_scan_input(graph: &PlanGraph, id: RelationId) -> bool {
    is_direct_file_scan_input_rec(graph, id, graph.relations().len())
}

fn find_existing_meta_attr(
    graph: &PlanGraph,
    items: &[SelectItem],
    attrs: &[Attribute],
    kind: MetaKind,
) -> Option<Attribute> {
    let mut i = 0usize;
    while i < items.len() && i < attrs.len() {
        if let SelectItem::Expression { expression, .. } = &items[i]
            && meta_kind_for_expr(graph, *expression) == Some(kind)
        {
            return Some(attrs[i].clone());
        }
        i += 1;
    }
    None
}

fn is_direct_file_scan_input_rec(graph: &PlanGraph, id: RelationId, fuel: usize) -> bool {
    if fuel == 0 {
        return false;
    }
    let Some(rel) = graph.relation(id) else {
        return false;
    };
    match &rel.kind {
        RelationKind::Scan(scan) => match &scan.read {
            Deferred::Ready(read) => read.is_file_scan,
            Deferred::Pending(_) => false,
        },
        RelationKind::SubqueryAlias(alias) => {
            is_direct_file_scan_input_rec(graph, alias.input, fuel - 1)
        }
        RelationKind::Cooperative(coop) => {
            is_direct_file_scan_input_rec(graph, coop.input, fuel - 1)
        }
        _ => false,
    }
}

fn subtree_has_file_scan_context(graph: &PlanGraph, id: RelationId) -> bool {
    subtree_has_file_scan_context_rec(graph, id, graph.relations().len())
}

fn subtree_has_file_scan_context_rec(graph: &PlanGraph, id: RelationId, fuel: usize) -> bool {
    if fuel == 0 {
        return false;
    }
    let next_fuel = fuel - 1;
    let Some(rel) = graph.relation(id) else {
        return false;
    };
    match &rel.kind {
        RelationKind::Scan(scan) => match &scan.read {
            Deferred::Ready(read) => read.is_file_scan,
            Deferred::Pending(_) => false,
        },
        RelationKind::Empty(_)
        | RelationKind::Values(_)
        | RelationKind::Range(_)
        | RelationKind::LocalRelation(_)
        | RelationKind::Aggregate(_)
        | RelationKind::Window(_)
        | RelationKind::PartitionedTopK(_)
        | RelationKind::Distinct(_)
        | RelationKind::Sort(_)
        | RelationKind::Limit(_)
        | RelationKind::LocalLimit(_)
        | RelationKind::Tail(_)
        | RelationKind::Sample(_) => false,
        RelationKind::Repartition(rep) => {
            if matches!(rep.kind, RepartitionKind::Coalesce) {
                subtree_has_file_scan_context_rec(graph, rep.input, next_fuel)
            } else {
                false
            }
        }
        RelationKind::SetOperation(op) => {
            subtree_has_file_scan_context_rec(graph, op.left, next_fuel)
                || subtree_has_file_scan_context_rec(graph, op.right, next_fuel)
        }
        RelationKind::Join(join) => {
            subtree_has_file_scan_context_rec(graph, join.left, next_fuel)
                || subtree_has_file_scan_context_rec(graph, join.right, next_fuel)
        }
        _ => match rel.kind.single_input() {
            Some(input) => subtree_has_file_scan_context_rec(graph, input, next_fuel),
            None => false,
        },
    }
}
