// SPDX-License-Identifier: Apache-2.0

use alloc::vec;
use alloc::vec::Vec;

use sail_plan_core::error::{PlanError, PlanResult};
use sail_plan_core::graph::data_type::{Attribute, DataType, Field, RelationSchema};
use sail_plan_core::graph::deferred::Deferred;
use sail_plan_core::graph::expression::{
    BinaryOperator, CallArgument, CastExpression, ColumnReference, Expression, ExpressionKind,
    ExpressionProperties, FunctionCall, InputSlot, SelectItem,
};
use sail_plan_core::graph::id::{
    AttributeId, DataTypeId, ExpressionId, InputIndex, RelationId, SiteId, SnapshotId, SourceId,
    SymbolId,
};
use sail_plan_core::graph::origin::Origin;
use sail_plan_core::graph::relation::{
    Filter, Project, PushedFilter, Relation, RelationKind, Scan, ScanRead,
};
use sail_plan_core::graph::{PlanGraph, PlanRoot};
use sail_plan_core::rewrite::{
    collect_referenced_attributes, is_pure_total_expression, push_unique_attribute, split_conjuncts,
};
use sail_plan_macros::rule;

/// Provider pushdown classification for one candidate filter conjunct.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FilterPushdownStatus {
    Exact,
    Inexact,
    Unsupported,
}

/// Candidate scan read description collected before asking the service provider.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ScanReadCandidate {
    pub scan_relation: RelationId,
    pub site: SiteId,
    pub source_id: SourceId,
    pub snapshot_id: Option<SnapshotId>,
    pub filter_relation: Option<RelationId>,
    pub candidate_filters: Vec<ExpressionId>,
    pub non_pushable_filters: Vec<ExpressionId>,
    pub required_from_above: Vec<AttributeId>,
}

/// Provider answer for one scan read site.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ScanReadDecision {
    pub scan_relation: RelationId,
    pub site: SiteId,
    pub filter_relation: Option<RelationId>,
    pub candidate_filters: Vec<ExpressionId>,
    pub non_pushable_filters: Vec<ExpressionId>,
    pub filter_statuses: Vec<FilterPushdownStatus>,
    pub required_from_above: Vec<AttributeId>,
    pub partition_count: u32,
}

fn push_all_unique(dst: &mut Vec<AttributeId>, src: &[AttributeId]) {
    let mut i: usize = 0;
    while i < src.len() {
        push_unique_attribute(dst, src[i]);
        i += 1;
    }
}

fn collect_schema_attr_ids(schema: &RelationSchema) -> Vec<AttributeId> {
    let mut attrs: Vec<AttributeId> = Vec::with_capacity(schema.attributes.len());
    let mut i: usize = 0;
    while i < schema.attributes.len() {
        attrs.push(schema.attributes[i].id);
        i += 1;
    }
    attrs
}

fn item_expr_opt(item: &SelectItem) -> Option<ExpressionId> {
    match item {
        SelectItem::Expression { expr, .. } => Some(*expr),
        SelectItem::Wildcard { .. } => None,
    }
}

fn collect_project_item_refs(
    graph: &PlanGraph,
    items: &[SelectItem],
) -> PlanResult<Vec<AttributeId>> {
    let mut child_need: Vec<AttributeId> = Vec::new();
    let mut i: usize = 0;
    let mut err: Option<PlanError> = None;
    while i < items.len() && err.is_none() {
        if let Some(expr) = item_expr_opt(&items[i]) {
            match collect_referenced_attributes(graph, expr) {
                Ok(refs) => push_all_unique(&mut child_need, refs.as_slice()),
                Err(e) => err = Some(e),
            }
        }
        i += 1;
    }
    match err {
        Some(e) => Err(e),
        None => Ok(child_need),
    }
}

fn clone_relation_opt(graph: &PlanGraph, rid: RelationId) -> Option<Relation> {
    let rel = graph.relation(rid)?;
    Some(rel.clone())
}

fn propagate_demand_one(
    graph: &PlanGraph,
    ridx: usize,
    parent_count: &mut [u32],
    demanded: &mut [Vec<AttributeId>],
) -> PlanResult<()> {
    let Some(rel) = clone_relation_opt(graph, RelationId(ridx as u32)) else {
        return Ok(());
    };
    let my_demand = demanded[ridx].clone();
    match &rel.kind {
        RelationKind::Project(project) => {
            let in_idx = project.input.0 as usize;
            if in_idx < parent_count.len() {
                parent_count[in_idx] = parent_count[in_idx].saturating_add(1);
            }
            let child_need = collect_project_item_refs(graph, project.items.as_slice())?;
            if in_idx < demanded.len() {
                push_all_unique(&mut demanded[in_idx], child_need.as_slice());
            }
        }
        RelationKind::Filter(filter) => {
            let in_idx = filter.input.0 as usize;
            if in_idx < parent_count.len() {
                parent_count[in_idx] = parent_count[in_idx].saturating_add(1);
            }
            let pred_refs = collect_referenced_attributes(graph, filter.predicate)?;
            if in_idx < demanded.len() {
                push_all_unique(&mut demanded[in_idx], my_demand.as_slice());
                push_all_unique(&mut demanded[in_idx], pred_refs.as_slice());
            }
        }
        RelationKind::SubqueryAlias(a) => {
            let in_idx = a.input.0 as usize;
            if in_idx < parent_count.len() {
                parent_count[in_idx] = parent_count[in_idx].saturating_add(1);
            }
            if in_idx < demanded.len() {
                push_all_unique(&mut demanded[in_idx], my_demand.as_slice());
            }
        }
        RelationKind::ExchangeWrite(w) => {
            let in_idx = w.input.0 as usize;
            if in_idx < parent_count.len() {
                parent_count[in_idx] = parent_count[in_idx].saturating_add(1);
            }
            if in_idx < demanded.len() {
                push_all_unique(&mut demanded[in_idx], my_demand.as_slice());
            }
        }
        RelationKind::ExchangeRead(r) => {
            let prod_idx = r.producer.0 as usize;
            if prod_idx < parent_count.len() {
                parent_count[prod_idx] = parent_count[prod_idx].saturating_add(1);
            }
        }
        RelationKind::Scan(_) | RelationKind::Empty(_) | RelationKind::FragmentInput(_) => {}
    }
    Ok(())
}

fn is_scan_relation(graph: &PlanGraph, rid: RelationId) -> bool {
    let Some(rel) = graph.relation(rid) else {
        return false;
    };
    matches!(rel.kind, RelationKind::Scan(_))
}

fn filter_child_if_direct_scan(graph: &PlanGraph, rid: RelationId) -> Option<RelationId> {
    let rel = graph.relation(rid)?;
    let RelationKind::Filter(filter) = &rel.kind else {
        return None;
    };
    if is_scan_relation(graph, filter.input) {
        Some(filter.input)
    } else {
        None
    }
}

fn filter_predicate_of(graph: &PlanGraph, fid: RelationId) -> Option<ExpressionId> {
    let frel = graph.relation(fid)?;
    match &frel.kind {
        RelationKind::Filter(f) => Some(f.predicate),
        _ => None,
    }
}

fn classify_conjuncts(
    graph: &PlanGraph,
    conjuncts: &[ExpressionId],
) -> (Vec<ExpressionId>, Vec<ExpressionId>) {
    let enable_pushdown = graph.context().planning.enable_filter_pushdown;
    let mut candidate_filters: Vec<ExpressionId> = Vec::new();
    let mut non_pushable_filters: Vec<ExpressionId> = Vec::new();
    let mut cidx: usize = 0;
    while cidx < conjuncts.len() {
        let conj = conjuncts[cidx];
        if enable_pushdown && is_pure_total_expression(graph, conj) {
            candidate_filters.push(conj);
        } else {
            non_pushable_filters.push(conj);
        }
        cidx += 1;
    }
    (candidate_filters, non_pushable_filters)
}

fn collect_one_candidate(
    graph: &PlanGraph,
    sidx: usize,
    scan_filter: &[Option<RelationId>],
    demanded: &[Vec<AttributeId>],
) -> PlanResult<Option<ScanReadCandidate>> {
    let Some(rel) = clone_relation_opt(graph, RelationId(sidx as u32)) else {
        return Ok(None);
    };
    let RelationKind::Scan(scan) = rel.kind else {
        return Ok(None);
    };
    if !scan.read.is_pending() {
        return Ok(None);
    }
    let Deferred::Ready(source_id) = scan.source else {
        return Err(PlanError::UnresolvedSource { origin: rel.origin });
    };
    let Deferred::Ready(snapshot_id) = scan.snapshot else {
        return Err(PlanError::UnresolvedSnapshot { origin: rel.origin });
    };
    let filter_rel = scan_filter[sidx];
    let (candidate_filters, non_pushable_filters) = match filter_rel {
        Some(fid) => match filter_predicate_of(graph, fid) {
            Some(pred) => {
                let conjuncts = split_conjuncts(graph, pred)?;
                classify_conjuncts(graph, conjuncts.as_slice())
            }
            None => (Vec::new(), Vec::new()),
        },
        None => (Vec::new(), Vec::new()),
    };
    let required_from_above = match filter_rel {
        Some(fid) => {
            let fidx = fid.0 as usize;
            if fidx < demanded.len() {
                demanded[fidx].clone()
            } else {
                Vec::new()
            }
        }
        None => demanded[sidx].clone(),
    };
    Ok(Some(ScanReadCandidate {
        scan_relation: RelationId(sidx as u32),
        site: scan.site,
        source_id,
        snapshot_id,
        filter_relation: filter_rel,
        candidate_filters,
        non_pushable_filters,
        required_from_above,
    }))
}

fn clone_root_schema_attrs(graph: &PlanGraph, root_id: RelationId) -> Option<Vec<AttributeId>> {
    let root_rel = graph.relation(root_id)?;
    let Deferred::Ready(schema) = &root_rel.schema else {
        return None;
    };
    Some(collect_schema_attr_ids(schema))
}

/// Collects pending scan read candidates along with pushable filter conjuncts and column demand.
pub fn collect_scan_read_candidates(graph: &PlanGraph) -> PlanResult<Vec<ScanReadCandidate>> {
    if !graph.validate_storage() {
        return Err(PlanError::InvalidStorage {
            origin: Origin::none(),
        });
    }
    let rel_count = graph.relations().len();
    let rel_reach = graph.reachable_relations();

    let mut parent_count: Vec<u32> = vec![0; rel_count];
    let mut demanded: Vec<Vec<AttributeId>> = vec![Vec::new(); rel_count];

    if let PlanRoot::Relation(root_id) = graph.root() {
        let root_idx = root_id.0 as usize;
        if root_idx < demanded.len()
            && let Some(attrs) = clone_root_schema_attrs(graph, root_id)
        {
            demanded[root_idx] = attrs;
        }
    }

    let mut ridx = rel_count;
    let mut err: Option<PlanError> = None;
    while ridx > 0 && err.is_none() {
        ridx -= 1;
        if ridx < rel_reach.len()
            && rel_reach[ridx]
            && let Err(e) = propagate_demand_one(
                graph,
                ridx,
                parent_count.as_mut_slice(),
                demanded.as_mut_slice(),
            )
        {
            err = Some(e);
        }
    }
    if let Some(e) = err {
        return Err(e);
    }

    // Find immediate Filter directly above each Scan when the Scan has a single parent.
    let mut scan_filter: Vec<Option<RelationId>> = vec![None; rel_count];
    let mut i: usize = 0;
    while i < rel_count {
        if i < rel_reach.len()
            && rel_reach[i]
            && let Some(scan_id) = filter_child_if_direct_scan(graph, RelationId(i as u32))
        {
            let s_idx = scan_id.0 as usize;
            if s_idx < parent_count.len() && parent_count[s_idx] == 1 {
                scan_filter[s_idx] = Some(RelationId(i as u32));
            }
        }
        i += 1;
    }

    let mut candidates: Vec<ScanReadCandidate> = Vec::new();
    let mut sidx: usize = 0;
    while sidx < rel_count && err.is_none() {
        if sidx < rel_reach.len() && rel_reach[sidx] {
            match collect_one_candidate(graph, sidx, scan_filter.as_slice(), demanded.as_slice()) {
                Ok(Some(cand)) => candidates.push(cand),
                Ok(None) => {}
                Err(e) => err = Some(e),
            }
        }
        sidx += 1;
    }
    if let Some(e) = err {
        return Err(e);
    }
    Ok(candidates)
}

/// Imports validated scan read decisions (`Exact`, `Inexact`, `Unsupported` pushdown and projection
/// pruning) into the graph, establishing `SourcesPrepared`.
#[rule(
    method = import_reads,
    requires(Desugared, ColumnsResolved, FunctionsResolved, WellTyped, Decorrelated),
    ensures(
        Desugared,
        ColumnsResolved,
        FunctionsResolved,
        WellTyped,
        Decorrelated,
        SourcesPrepared,
    ),
    preserves(EffectsPlanned, DomainsConsistent),
)]
pub struct ImportScanReads {
    pub decisions: Vec<ScanReadDecision>,
}

impl ImportScanReads {
    fn import_reads(&self, mut graph: PlanGraph) -> PlanResult<PlanGraph> {
        let orig_rel_count = graph.relations().len();
        let rel_reach = graph.reachable_relations();
        let bool_type = graph.add_data_type(DataType::Boolean)?;
        let and_name = graph.intern_str("and")?;
        let enable_proj_pruning = graph.context().planning.enable_projection_pruning;

        let mut rel_map: Vec<Option<RelationId>> = vec![None; orig_rel_count];
        let mut filter_residual: Vec<Option<Option<ExpressionId>>> = vec![None; orig_rel_count];

        let mut ridx: usize = 0;
        let mut err: Option<PlanError> = None;
        while ridx < orig_rel_count && err.is_none() {
            if ridx < rel_reach.len() && rel_reach[ridx] {
                match import_one_relation(
                    &mut graph,
                    ridx,
                    self.decisions.as_slice(),
                    bool_type,
                    and_name,
                    enable_proj_pruning,
                    rel_map.as_slice(),
                    filter_residual.as_mut_slice(),
                ) {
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

fn clone_ready_schema(
    graph: &PlanGraph,
    rid: RelationId,
    origin: Origin,
) -> PlanResult<RelationSchema> {
    let Some(rel) = graph.relation(rid) else {
        return Err(PlanError::InvalidStorage { origin });
    };
    let Some(schema) = rel.schema.as_ready() else {
        return Err(PlanError::InvalidStorage { origin });
    };
    Ok(schema.clone())
}

fn source_supports_proj_pushdown(
    graph: &PlanGraph,
    source_id: SourceId,
    origin: Origin,
) -> PlanResult<bool> {
    let Some(source_def) = graph.resources().source(source_id) else {
        return Err(PlanError::UnresolvedSource { origin });
    };
    Ok(source_def.capabilities.supports_projection_pushdown)
}

fn partition_pushed_and_residual(
    graph: &mut PlanGraph,
    dec: &ScanReadDecision,
    orig_schema: &RelationSchema,
) -> PlanResult<(Vec<PushedFilter>, Vec<ExpressionId>)> {
    let mut pushed: Vec<PushedFilter> = Vec::new();
    let mut residuals: Vec<ExpressionId> = Vec::new();
    let mut i: usize = 0;
    let mut err: Option<PlanError> = None;
    while i < dec.candidate_filters.len() && err.is_none() {
        let expr_id = dec.candidate_filters[i];
        let status = dec.filter_statuses[i];
        match status {
            FilterPushdownStatus::Exact => {
                match bind_expr_to_source_schema(graph, expr_id, orig_schema) {
                    Ok(bound_expr) => pushed.push(PushedFilter {
                        expr: bound_expr,
                        exact: true,
                    }),
                    Err(e) => err = Some(e),
                }
            }
            FilterPushdownStatus::Inexact => {
                match bind_expr_to_source_schema(graph, expr_id, orig_schema) {
                    Ok(bound_expr) => {
                        pushed.push(PushedFilter {
                            expr: bound_expr,
                            exact: false,
                        });
                        residuals.push(expr_id);
                    }
                    Err(e) => err = Some(e),
                }
            }
            FilterPushdownStatus::Unsupported => {
                residuals.push(expr_id);
            }
        }
        i += 1;
    }
    if let Some(e) = err {
        return Err(e);
    }
    let mut k: usize = 0;
    while k < dec.non_pushable_filters.len() {
        residuals.push(dec.non_pushable_filters[k]);
        k += 1;
    }
    Ok((pushed, residuals))
}

fn collect_residual_needed_attrs(
    graph: &PlanGraph,
    base: Vec<AttributeId>,
    residuals: &[ExpressionId],
) -> PlanResult<Vec<AttributeId>> {
    let mut needed = base;
    let mut i: usize = 0;
    let mut err: Option<PlanError> = None;
    while i < residuals.len() && err.is_none() {
        match collect_referenced_attributes(graph, residuals[i]) {
            Ok(refs) => push_all_unique(&mut needed, refs.as_slice()),
            Err(e) => err = Some(e),
        }
        i += 1;
    }
    match err {
        Some(e) => Err(e),
        None => Ok(needed),
    }
}

fn prune_scan_schema(
    orig_schema: RelationSchema,
    needed_attrs: &[AttributeId],
) -> (Option<Vec<u32>>, RelationSchema) {
    let mut indices: Vec<u32> = Vec::new();
    let mut attrs: Vec<Attribute> = Vec::new();
    let mut pos: usize = 0;
    while pos < orig_schema.attributes.len() {
        if contains_attr(needed_attrs, orig_schema.attributes[pos].id) {
            indices.push(pos as u32);
            attrs.push(orig_schema.attributes[pos].clone());
        }
        pos += 1;
    }
    if indices.len() == orig_schema.attributes.len() {
        (None, orig_schema)
    } else {
        (
            Some(indices),
            RelationSchema {
                attributes: attrs,
                metadata: orig_schema.metadata,
            },
        )
    }
}

fn record_filter_residual(
    graph: &mut PlanGraph,
    filter_relation: Option<RelationId>,
    residuals: &[ExpressionId],
    bool_type: DataTypeId,
    and_name: SymbolId,
    origin: Origin,
    filter_residual: &mut [Option<Option<ExpressionId>>],
) -> PlanResult<()> {
    let Some(fid) = filter_relation else {
        return Ok(());
    };
    let combined = combine_conjuncts(graph, residuals, bool_type, and_name, origin)?;
    let fidx = fid.0 as usize;
    if fidx < filter_residual.len() {
        filter_residual[fidx] = Some(combined);
    }
    Ok(())
}

fn maybe_prune_scan_schema(
    enable_proj_pruning: bool,
    supports_proj: bool,
    orig_schema: RelationSchema,
    needed_attrs: &[AttributeId],
) -> (Option<Vec<u32>>, RelationSchema) {
    if !enable_proj_pruning || !supports_proj || needed_attrs.is_empty() {
        return (None, orig_schema);
    }
    prune_scan_schema(orig_schema, needed_attrs)
}

#[expect(clippy::too_many_arguments)]
fn apply_scan_decision(
    graph: &mut PlanGraph,
    scan: Scan,
    orig_schema: RelationSchema,
    origin: Origin,
    dec: ScanReadDecision,
    supports_proj: bool,
    bool_type: DataTypeId,
    and_name: SymbolId,
    enable_proj_pruning: bool,
    filter_residual: &mut [Option<Option<ExpressionId>>],
) -> PlanResult<RelationId> {
    if dec.filter_statuses.len() != dec.candidate_filters.len() || dec.partition_count == 0 {
        return Err(PlanError::InvalidResponse { origin });
    }
    let (pushed, residuals) = partition_pushed_and_residual(graph, &dec, &orig_schema)?;
    let needed_attrs = collect_residual_needed_attrs(
        graph,
        dec.required_from_above.clone(),
        residuals.as_slice(),
    )?;
    record_filter_residual(
        graph,
        dec.filter_relation,
        residuals.as_slice(),
        bool_type,
        and_name,
        origin,
        filter_residual,
    )?;
    let (projection, new_schema) = maybe_prune_scan_schema(
        enable_proj_pruning,
        supports_proj,
        orig_schema,
        needed_attrs.as_slice(),
    );
    graph.append_relation_detached(Relation {
        kind: RelationKind::Scan(Scan {
            site: scan.site,
            source: scan.source,
            snapshot: scan.snapshot,
            read: Deferred::Ready(ScanRead {
                projection,
                pushed_filters: pushed,
                partition_count: dec.partition_count,
            }),
        }),
        schema: Deferred::Ready(new_schema),
        origin,
    })
}

#[expect(clippy::too_many_arguments)]
fn import_one_scan(
    graph: &mut PlanGraph,
    rid: RelationId,
    scan: Scan,
    schema: Deferred<RelationSchema>,
    origin: Origin,
    decisions: &[ScanReadDecision],
    bool_type: DataTypeId,
    and_name: SymbolId,
    enable_proj_pruning: bool,
    filter_residual: &mut [Option<Option<ExpressionId>>],
) -> PlanResult<RelationId> {
    let Deferred::Ready(source_id) = scan.source else {
        return Err(PlanError::UnresolvedSource { origin });
    };
    let Deferred::Ready(orig_schema) = schema else {
        return Err(PlanError::InvalidStorage { origin });
    };
    let supports_proj = source_supports_proj_pushdown(graph, source_id, origin)?;
    let decision = find_decision(decisions, rid, scan.site);
    match decision {
        Some(dec) => apply_scan_decision(
            graph,
            scan,
            orig_schema,
            origin,
            dec,
            supports_proj,
            bool_type,
            and_name,
            enable_proj_pruning,
            filter_residual,
        ),
        None => {
            if scan.read.is_ready() {
                graph.append_relation_detached(Relation {
                    kind: RelationKind::Scan(scan),
                    schema: Deferred::Ready(orig_schema),
                    origin,
                })
            } else {
                Err(PlanError::UnresolvedSource { origin })
            }
        }
    }
}

fn import_one_relation(
    graph: &mut PlanGraph,
    ridx: usize,
    decisions: &[ScanReadDecision],
    bool_type: DataTypeId,
    and_name: SymbolId,
    enable_proj_pruning: bool,
    rel_map: &[Option<RelationId>],
    filter_residual: &mut [Option<Option<ExpressionId>>],
) -> PlanResult<RelationId> {
    let rid = RelationId(ridx as u32);
    let Some(rel) = clone_relation_opt(graph, rid) else {
        return Err(PlanError::InvalidStorage {
            origin: Origin::none(),
        });
    };
    match rel.kind {
        RelationKind::Scan(scan) => import_one_scan(
            graph,
            rid,
            scan,
            rel.schema,
            rel.origin,
            decisions,
            bool_type,
            and_name,
            enable_proj_pruning,
            filter_residual,
        ),
        RelationKind::Filter(filter) => {
            let mapped_input = lookup_rel(rel_map, filter.input, rel.origin)?;
            let child_schema = clone_ready_schema(graph, mapped_input, rel.origin)?;
            let override_pred = filter_residual[ridx];
            match override_pred {
                Some(None) => Ok(mapped_input),
                Some(Some(res_pred)) => graph.append_relation_detached(Relation {
                    kind: RelationKind::Filter(Filter {
                        input: mapped_input,
                        predicate: res_pred,
                    }),
                    schema: Deferred::Ready(child_schema),
                    origin: rel.origin,
                }),
                None => graph.append_relation_detached(Relation {
                    kind: RelationKind::Filter(Filter {
                        input: mapped_input,
                        predicate: filter.predicate,
                    }),
                    schema: Deferred::Ready(child_schema),
                    origin: rel.origin,
                }),
            }
        }
        RelationKind::Project(project) => {
            let mapped_input = lookup_rel(rel_map, project.input, rel.origin)?;
            graph.append_relation_detached(Relation {
                kind: RelationKind::Project(Project {
                    input: mapped_input,
                    items: project.items,
                }),
                schema: rel.schema,
                origin: rel.origin,
            })
        }
        _ => Ok(rid),
    }
}

fn decision_matches(dec: &ScanReadDecision, rel: RelationId, site: SiteId) -> bool {
    dec.scan_relation == rel && dec.site == site
}

fn find_decision(
    decisions: &[ScanReadDecision],
    rel: RelationId,
    site: SiteId,
) -> Option<ScanReadDecision> {
    let mut i: usize = 0;
    let mut found: Option<ScanReadDecision> = None;
    while i < decisions.len() && found.is_none() {
        if decision_matches(&decisions[i], rel, site) {
            found = Some(decisions[i].clone());
        }
        i += 1;
    }
    found
}

fn contains_attr(list: &[AttributeId], target: AttributeId) -> bool {
    let mut i: usize = 0;
    let mut found = false;
    while i < list.len() && !found {
        if list[i] == target {
            found = true;
        }
        i += 1;
    }
    found
}

fn expr_field_and_props(
    graph: &PlanGraph,
    eid: ExpressionId,
    origin: Origin,
) -> PlanResult<(Field, ExpressionProperties)> {
    let Some(e) = graph.expression(eid) else {
        return Err(PlanError::InvalidStorage { origin });
    };
    let Some(f) = e.field.as_ready() else {
        return Err(PlanError::InvalidStorage { origin });
    };
    let Some(p) = e.properties.as_ready() else {
        return Err(PlanError::InvalidStorage { origin });
    };
    Ok((f.clone(), *p))
}

fn combine_two_and(
    graph: &mut PlanGraph,
    acc: ExpressionId,
    next: ExpressionId,
    bool_type: DataTypeId,
    name: SymbolId,
    origin: Origin,
) -> PlanResult<ExpressionId> {
    let (lf, lp) = expr_field_and_props(graph, acc, origin)?;
    let (rf, rp) = expr_field_and_props(graph, next, origin)?;
    graph.append_expression(Expression {
        kind: ExpressionKind::Binary {
            op: BinaryOperator::And,
            left: acc,
            right: next,
        },
        field: Deferred::Ready(Field::new(name, bool_type, lf.nullable || rf.nullable)),
        properties: Deferred::Ready(ExpressionProperties {
            volatile: lp.volatile || rp.volatile,
            fallible: lp.fallible || rp.fallible,
            constant: lp.constant && rp.constant,
        }),
        origin,
    })
}

fn combine_conjuncts(
    graph: &mut PlanGraph,
    conjuncts: &[ExpressionId],
    bool_type: DataTypeId,
    name: SymbolId,
    origin: Origin,
) -> PlanResult<Option<ExpressionId>> {
    if conjuncts.is_empty() {
        return Ok(None);
    }
    let mut acc = conjuncts[0];
    let mut i: usize = 1;
    let mut err: Option<PlanError> = None;
    while i < conjuncts.len() && err.is_none() {
        match combine_two_and(graph, acc, conjuncts[i], bool_type, name, origin) {
            Ok(next_acc) => acc = next_acc,
            Err(e) => err = Some(e),
        }
        i += 1;
    }
    match err {
        Some(e) => Err(e),
        None => Ok(Some(acc)),
    }
}

fn push_call_args_rev(args: &[CallArgument], stack: &mut Vec<(ExpressionId, bool)>) {
    let mut i = args.len();
    while i > 0 {
        i -= 1;
        stack.push((args[i].expr, false));
    }
}

fn map_call_args(
    args_in: &[CallArgument],
    mapped: &[Option<ExpressionId>],
    origin: Origin,
) -> PlanResult<Vec<CallArgument>> {
    let mut args = Vec::with_capacity(args_in.len());
    let mut i: usize = 0;
    let mut err: Option<PlanError> = None;
    while i < args_in.len() && err.is_none() {
        let arg_name = args_in[i].name;
        let arg_expr = args_in[i].expr;
        match lookup_mapped(arg_expr, mapped, origin) {
            Ok(new_expr) => args.push(CallArgument {
                name: arg_name,
                expr: new_expr,
            }),
            Err(e) => err = Some(e),
        }
        i += 1;
    }
    match err {
        Some(e) => Err(e),
        None => Ok(args),
    }
}

fn clone_expression(graph: &PlanGraph, eid: ExpressionId) -> PlanResult<Expression> {
    let Some(expr) = graph.expression(eid) else {
        return Err(PlanError::InvalidIndex {
            origin: Origin::none(),
        });
    };
    Ok(expr.clone())
}

fn bind_source_step(
    graph: &mut PlanGraph,
    eid: ExpressionId,
    ready: bool,
    source_rel_schema: &RelationSchema,
    mapped: &mut [Option<ExpressionId>],
    stack: &mut Vec<(ExpressionId, bool)>,
) -> PlanResult<()> {
    let idx = eid.0 as usize;
    if idx < mapped.len() {
        let existing = mapped[idx];
        if existing.is_some() {
            return Ok(());
        }
    }
    let expr = clone_expression(graph, eid)?;
    if !ready {
        stack.push((eid, true));
        match &expr.kind {
            ExpressionKind::Literal(_) | ExpressionKind::Column(_) => {}
            ExpressionKind::Unary { expr: child, .. } => stack.push((*child, false)),
            ExpressionKind::Binary { left, right, .. } => {
                stack.push((*right, false));
                stack.push((*left, false));
            }
            ExpressionKind::Cast(cast) => stack.push((cast.expr, false)),
            ExpressionKind::FunctionCall(call) => {
                push_call_args_rev(call.arguments.as_slice(), stack);
            }
            ExpressionKind::Alias(_) | ExpressionKind::Between(_) => {
                return Err(PlanError::ConstraintViolation {
                    origin: expr.origin,
                });
            }
        }
        return Ok(());
    }

    let new_kind = match expr.kind {
        ExpressionKind::Literal(tv) => ExpressionKind::Literal(tv),
        ExpressionKind::Column(col) => match col {
            ColumnReference::Resolved(attr_id) => {
                let Some(pos) = source_rel_schema.position_of(attr_id) else {
                    return Err(PlanError::UnresolvedColumn {
                        origin: expr.origin,
                    });
                };
                ExpressionKind::Column(ColumnReference::Bound {
                    attribute: attr_id,
                    slot: InputSlot {
                        input: InputIndex(0),
                        position: pos,
                    },
                })
            }
            ColumnReference::Bound { attribute, slot } => {
                ExpressionKind::Column(ColumnReference::Bound { attribute, slot })
            }
            ColumnReference::Unresolved(_) => {
                return Err(PlanError::UnresolvedColumn {
                    origin: expr.origin,
                });
            }
        },
        ExpressionKind::Unary { op, expr: child } => ExpressionKind::Unary {
            op,
            expr: lookup_mapped(child, mapped, expr.origin)?,
        },
        ExpressionKind::Binary { op, left, right } => ExpressionKind::Binary {
            op,
            left: lookup_mapped(left, mapped, expr.origin)?,
            right: lookup_mapped(right, mapped, expr.origin)?,
        },
        ExpressionKind::Cast(cast) => ExpressionKind::Cast(CastExpression {
            expr: lookup_mapped(cast.expr, mapped, expr.origin)?,
            target_type: cast.target_type,
            naming: cast.naming,
            is_try: cast.is_try,
        }),
        ExpressionKind::FunctionCall(call) => {
            let args = map_call_args(call.arguments.as_slice(), mapped, expr.origin)?;
            ExpressionKind::FunctionCall(FunctionCall {
                site: call.site,
                function: call.function,
                arguments: args,
            })
        }
        ExpressionKind::Alias(_) | ExpressionKind::Between(_) => {
            return Err(PlanError::ConstraintViolation {
                origin: expr.origin,
            });
        }
    };
    let new_id = graph.append_expression(Expression {
        kind: new_kind,
        field: expr.field,
        properties: expr.properties,
        origin: expr.origin,
    })?;
    if idx < mapped.len() {
        mapped[idx] = Some(new_id);
    }
    Ok(())
}

/// Rewrites an expression tree so every column reference is bound to its position in the full
/// scan source schema before projection pruning removes exact-filter-only columns.
fn bind_expr_to_source_schema(
    graph: &mut PlanGraph,
    root: ExpressionId,
    source_rel_schema: &RelationSchema,
) -> PlanResult<ExpressionId> {
    let orig_len = graph.expressions().len();
    let mut mapped: Vec<Option<ExpressionId>> = vec![None; orig_len];
    let mut stack: Vec<(ExpressionId, bool)> = Vec::new();
    stack.push((root, false));

    let mut err: Option<PlanError> = None;
    while let Some((eid, ready)) = stack.pop() {
        if err.is_none()
            && let Err(e) = bind_source_step(
                graph,
                eid,
                ready,
                source_rel_schema,
                mapped.as_mut_slice(),
                &mut stack,
            )
        {
            err = Some(e);
        }
    }
    if let Some(e) = err {
        return Err(e);
    }

    lookup_mapped(root, mapped.as_slice(), Origin::none())
}

fn lookup_mapped(
    id: ExpressionId,
    mapped: &[Option<ExpressionId>],
    origin: Origin,
) -> PlanResult<ExpressionId> {
    let idx = id.0 as usize;
    if idx < mapped.len() {
        let entry = mapped[idx];
        match entry {
            Some(new_id) => Ok(new_id),
            None => Err(PlanError::InvalidIndex { origin }),
        }
    } else {
        Err(PlanError::InvalidIndex { origin })
    }
}
