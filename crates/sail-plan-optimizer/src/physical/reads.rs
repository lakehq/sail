// SPDX-License-Identifier: Apache-2.0

use alloc::vec;
use alloc::vec::Vec;

use sail_plan_core::error::{PlanError, PlanResult};
use sail_plan_core::graph::data_type::{Attribute, DataType, RelationSchema};
use sail_plan_core::graph::deferred::Deferred;
use sail_plan_core::graph::expression::{
    CastExpression, ColumnReference, Expression, ExpressionKind, FunctionCall, InputSlot,
    SelectItem,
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
    ExpressionRewriter, RelationRewriter, collect_referenced_attributes, combine_conjuncts,
    is_pure_total_expression, lookup_mapped_expression, lookup_mapped_relation,
    push_unique_attributes, remap_call_arguments, rewrite_expression, rewrite_reachable_relations,
    split_conjuncts,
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

fn collect_schema_attribute_ids(schema: &RelationSchema) -> Vec<AttributeId> {
    let mut attributes: Vec<AttributeId> = Vec::with_capacity(schema.attributes.len());
    for attribute in &schema.attributes {
        attributes.push(attribute.id);
    }
    attributes
}

fn collect_project_item_references(
    graph: &PlanGraph,
    items: &[SelectItem],
) -> PlanResult<Vec<AttributeId>> {
    let mut needed: Vec<AttributeId> = Vec::new();
    for item in items {
        if let SelectItem::Expression { expr, .. } = item {
            let referenced = collect_referenced_attributes(graph, *expr)?;
            push_unique_attributes(&mut needed, referenced.as_slice());
        }
    }
    Ok(needed)
}

fn propagate_demand_one(
    graph: &PlanGraph,
    relation_index: usize,
    parent_count: &mut [u32],
    demanded: &mut [Vec<AttributeId>],
) -> PlanResult<()> {
    let Some(relation) = graph.relation(RelationId(relation_index as u32)) else {
        return Ok(());
    };
    let current_demand = demanded[relation_index].clone();
    match &relation.kind {
        RelationKind::Project(project) => {
            let input_index = project.input.0 as usize;
            if input_index < parent_count.len() {
                parent_count[input_index] = parent_count[input_index].saturating_add(1);
            }
            let child_needed = collect_project_item_references(graph, project.items.as_slice())?;
            if input_index < demanded.len() {
                push_unique_attributes(&mut demanded[input_index], child_needed.as_slice());
            }
        }
        RelationKind::Filter(filter) => {
            let input_index = filter.input.0 as usize;
            if input_index < parent_count.len() {
                parent_count[input_index] = parent_count[input_index].saturating_add(1);
            }
            let predicate_references = collect_referenced_attributes(graph, filter.predicate)?;
            if input_index < demanded.len() {
                push_unique_attributes(&mut demanded[input_index], current_demand.as_slice());
                push_unique_attributes(&mut demanded[input_index], predicate_references.as_slice());
            }
        }
        RelationKind::SubqueryAlias(alias) => {
            let input_index = alias.input.0 as usize;
            if input_index < parent_count.len() {
                parent_count[input_index] = parent_count[input_index].saturating_add(1);
            }
            if input_index < demanded.len() {
                push_unique_attributes(&mut demanded[input_index], current_demand.as_slice());
            }
        }
        RelationKind::ExchangeWrite(write) => {
            let input_index = write.input.0 as usize;
            if input_index < parent_count.len() {
                parent_count[input_index] = parent_count[input_index].saturating_add(1);
            }
            if input_index < demanded.len() {
                push_unique_attributes(&mut demanded[input_index], current_demand.as_slice());
            }
        }
        RelationKind::ExchangeRead(read) => {
            let producer_index = read.producer.0 as usize;
            if producer_index < parent_count.len() {
                parent_count[producer_index] = parent_count[producer_index].saturating_add(1);
            }
        }
        RelationKind::Scan(_) | RelationKind::Empty(_) | RelationKind::FragmentInput(_) => {}
    }
    Ok(())
}

fn propagate_all_demand(
    graph: &PlanGraph,
    relation_count: usize,
    reachable: &[bool],
    parent_count: &mut [u32],
    demanded: &mut [Vec<AttributeId>],
) -> PlanResult<()> {
    for i in 0..relation_count {
        let relation_index = relation_count - 1 - i;
        if relation_index < reachable.len() && reachable[relation_index] {
            propagate_demand_one(graph, relation_index, parent_count, demanded)?;
        }
    }
    Ok(())
}

fn is_scan_relation(graph: &PlanGraph, relation_id: RelationId) -> bool {
    match graph.relation(relation_id) {
        Some(relation) => matches!(relation.kind, RelationKind::Scan(_)),
        None => false,
    }
}

fn filter_child_if_direct_scan(graph: &PlanGraph, relation_id: RelationId) -> Option<RelationId> {
    let relation = graph.relation(relation_id)?;
    let RelationKind::Filter(filter) = &relation.kind else {
        return None;
    };
    if is_scan_relation(graph, filter.input) {
        Some(filter.input)
    } else {
        None
    }
}

fn filter_predicate_of(graph: &PlanGraph, filter_id: RelationId) -> Option<ExpressionId> {
    let relation = graph.relation(filter_id)?;
    match &relation.kind {
        RelationKind::Filter(filter) => Some(filter.predicate),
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
    for &conjunct in conjuncts {
        if enable_pushdown && is_pure_total_expression(graph, conjunct) {
            candidate_filters.push(conjunct);
        } else {
            non_pushable_filters.push(conjunct);
        }
    }
    (candidate_filters, non_pushable_filters)
}

fn collect_one_candidate(
    graph: &PlanGraph,
    scan_index: usize,
    scan_filter: &[Option<RelationId>],
    demanded: &[Vec<AttributeId>],
) -> PlanResult<Option<ScanReadCandidate>> {
    let scan_relation = RelationId(scan_index as u32);
    let Some(relation) = graph.relation(scan_relation) else {
        return Ok(None);
    };
    let RelationKind::Scan(scan) = &relation.kind else {
        return Ok(None);
    };
    if !scan.read.is_pending() {
        return Ok(None);
    }
    let Deferred::Ready(source_id) = scan.source else {
        return Err(PlanError::UnresolvedSource {
            origin: relation.origin,
        });
    };
    let Deferred::Ready(snapshot_id) = scan.snapshot else {
        return Err(PlanError::UnresolvedSnapshot {
            origin: relation.origin,
        });
    };
    let filter_relation = scan_filter[scan_index];
    let (candidate_filters, non_pushable_filters) = match filter_relation {
        Some(filter_id) => match filter_predicate_of(graph, filter_id) {
            Some(predicate) => {
                let conjuncts = split_conjuncts(graph, predicate)?;
                classify_conjuncts(graph, conjuncts.as_slice())
            }
            None => (Vec::new(), Vec::new()),
        },
        None => (Vec::new(), Vec::new()),
    };
    let required_from_above = match filter_relation {
        Some(filter_id) => match demanded.get(filter_id.0 as usize) {
            Some(attributes) => attributes.clone(),
            None => Vec::new(),
        },
        None => demanded[scan_index].clone(),
    };
    Ok(Some(ScanReadCandidate {
        scan_relation,
        site: scan.site,
        source_id,
        snapshot_id,
        filter_relation,
        candidate_filters,
        non_pushable_filters,
        required_from_above,
    }))
}

fn find_direct_scan_filters(
    graph: &PlanGraph,
    relation_count: usize,
    reachable: &[bool],
    parent_count: &[u32],
) -> Vec<Option<RelationId>> {
    let mut scan_filter: Vec<Option<RelationId>> = vec![None; relation_count];
    for i in 0..relation_count {
        if i < reachable.len()
            && reachable[i]
            && let Some(scan_id) = filter_child_if_direct_scan(graph, RelationId(i as u32))
        {
            let scan_index = scan_id.0 as usize;
            if scan_index < parent_count.len() && parent_count[scan_index] == 1 {
                scan_filter[scan_index] = Some(RelationId(i as u32));
            }
        }
    }
    scan_filter
}

fn collect_all_candidates(
    graph: &PlanGraph,
    relation_count: usize,
    reachable: &[bool],
    scan_filter: &[Option<RelationId>],
    demanded: &[Vec<AttributeId>],
) -> PlanResult<Vec<ScanReadCandidate>> {
    let mut candidates: Vec<ScanReadCandidate> = Vec::new();
    for i in 0..relation_count {
        if i < reachable.len()
            && reachable[i]
            && let Some(candidate) = collect_one_candidate(graph, i, scan_filter, demanded)?
        {
            candidates.push(candidate);
        }
    }
    Ok(candidates)
}

/// Collects pending scan read candidates along with pushable filter conjuncts and column demand.
pub fn collect_scan_read_candidates(graph: &PlanGraph) -> PlanResult<Vec<ScanReadCandidate>> {
    if !graph.validate_storage() {
        return Err(PlanError::InvalidStorage {
            origin: Origin::none(),
        });
    }
    let relation_count = graph.relations().len();
    let reachable = graph.reachable_relations();

    let mut parent_count: Vec<u32> = vec![0; relation_count];
    let mut demanded: Vec<Vec<AttributeId>> = vec![Vec::new(); relation_count];

    if let PlanRoot::Relation(root_id) = graph.root() {
        let root_index = root_id.0 as usize;
        if root_index < demanded.len()
            && let Some(schema) = graph.relation_schema(root_id)
        {
            demanded[root_index] = collect_schema_attribute_ids(schema);
        }
    }

    propagate_all_demand(
        graph,
        relation_count,
        reachable.as_slice(),
        parent_count.as_mut_slice(),
        demanded.as_mut_slice(),
    )?;

    // Find immediate Filter directly above each Scan when the Scan has a single parent.
    let scan_filter = find_direct_scan_filters(
        graph,
        relation_count,
        reachable.as_slice(),
        parent_count.as_slice(),
    );

    collect_all_candidates(
        graph,
        relation_count,
        reachable.as_slice(),
        scan_filter.as_slice(),
        demanded.as_slice(),
    )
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

struct ImportScanReadsRewriter<'a> {
    decisions: &'a [ScanReadDecision],
    boolean_type: DataTypeId,
    and_name: SymbolId,
    enable_projection_pruning: bool,
    filter_residual: Vec<Option<Option<ExpressionId>>>,
}

impl RelationRewriter for ImportScanReadsRewriter<'_> {
    fn rewrite_relation(
        &mut self,
        graph: &mut PlanGraph,
        relation_id: RelationId,
        relation_map: &[Option<RelationId>],
    ) -> PlanResult<RelationId> {
        let relation = graph.require_relation(relation_id, Origin::none())?.clone();
        let index = relation_id.0 as usize;
        match relation.kind {
            RelationKind::Scan(scan) => import_one_scan(
                graph,
                relation_id,
                scan,
                relation.schema,
                relation.origin,
                self.decisions,
                self.boolean_type,
                self.and_name,
                self.enable_projection_pruning,
                self.filter_residual.as_mut_slice(),
            ),
            RelationKind::Filter(filter) => {
                let mapped_input =
                    lookup_mapped_relation(relation_map, filter.input, relation.origin)?;
                let child_schema = graph
                    .require_relation_schema(mapped_input, relation.origin)?
                    .clone();
                let override_predicate = self.filter_residual[index];
                match override_predicate {
                    Some(None) => Ok(mapped_input),
                    Some(Some(residual_predicate)) => graph.append_relation_detached(Relation {
                        kind: RelationKind::Filter(Filter {
                            input: mapped_input,
                            predicate: residual_predicate,
                        }),
                        schema: Deferred::Ready(child_schema),
                        origin: relation.origin,
                    }),
                    None => graph.append_relation_detached(Relation {
                        kind: RelationKind::Filter(Filter {
                            input: mapped_input,
                            predicate: filter.predicate,
                        }),
                        schema: Deferred::Ready(child_schema),
                        origin: relation.origin,
                    }),
                }
            }
            RelationKind::Project(project) => {
                let mapped_input =
                    lookup_mapped_relation(relation_map, project.input, relation.origin)?;
                graph.append_relation_detached(Relation {
                    kind: RelationKind::Project(Project {
                        input: mapped_input,
                        items: project.items,
                    }),
                    schema: relation.schema,
                    origin: relation.origin,
                })
            }
            _ => Ok(relation_id),
        }
    }
}

impl ImportScanReads {
    fn import_reads(&self, mut graph: PlanGraph) -> PlanResult<PlanGraph> {
        let original_count = graph.relations().len();
        let boolean_type = graph.add_data_type(DataType::Boolean)?;
        let and_name = graph.intern_symbol("and")?;
        let enable_projection_pruning = graph.context().planning.enable_projection_pruning;
        let mut rewriter = ImportScanReadsRewriter {
            decisions: self.decisions.as_slice(),
            boolean_type,
            and_name,
            enable_projection_pruning,
            filter_residual: vec![None; original_count],
        };
        rewrite_reachable_relations(graph, &mut rewriter)
    }
}

fn source_supports_projection_pushdown(
    graph: &PlanGraph,
    source_id: SourceId,
    origin: Origin,
) -> PlanResult<bool> {
    let source = graph.require_source(source_id, origin)?;
    Ok(source.capabilities.supports_projection_pushdown)
}

fn classify_candidate_filters(
    graph: &mut PlanGraph,
    decision: &ScanReadDecision,
    original_schema: &RelationSchema,
) -> PlanResult<(Vec<PushedFilter>, Vec<ExpressionId>)> {
    let mut pushed: Vec<PushedFilter> = Vec::new();
    let mut residuals: Vec<ExpressionId> = Vec::new();
    for (i, &expression_id) in decision.candidate_filters.iter().enumerate() {
        match decision.filter_statuses[i] {
            FilterPushdownStatus::Exact => {
                let bound =
                    bind_expression_to_source_schema(graph, expression_id, original_schema)?;
                pushed.push(PushedFilter {
                    expr: bound,
                    exact: true,
                });
            }
            FilterPushdownStatus::Inexact => {
                let bound =
                    bind_expression_to_source_schema(graph, expression_id, original_schema)?;
                pushed.push(PushedFilter {
                    expr: bound,
                    exact: false,
                });
                residuals.push(expression_id);
            }
            FilterPushdownStatus::Unsupported => {
                residuals.push(expression_id);
            }
        }
    }
    Ok((pushed, residuals))
}

fn partition_pushed_and_residual(
    graph: &mut PlanGraph,
    decision: &ScanReadDecision,
    original_schema: &RelationSchema,
) -> PlanResult<(Vec<PushedFilter>, Vec<ExpressionId>)> {
    let (pushed, mut residuals) = classify_candidate_filters(graph, decision, original_schema)?;
    residuals.extend_from_slice(decision.non_pushable_filters.as_slice());
    Ok((pushed, residuals))
}

fn collect_residual_needed_attributes(
    graph: &PlanGraph,
    base: Vec<AttributeId>,
    residuals: &[ExpressionId],
) -> PlanResult<Vec<AttributeId>> {
    let mut needed = base;
    for &residual in residuals {
        let referenced = collect_referenced_attributes(graph, residual)?;
        push_unique_attributes(&mut needed, referenced.as_slice());
    }
    Ok(needed)
}

fn prune_scan_schema(
    original_schema: RelationSchema,
    needed_attributes: &[AttributeId],
) -> (Option<Vec<u32>>, RelationSchema) {
    let mut indices: Vec<u32> = Vec::new();
    let mut attributes: Vec<Attribute> = Vec::new();
    for (i, attribute) in original_schema.attributes.iter().enumerate() {
        if needed_attributes.contains(&attribute.id) {
            indices.push(i as u32);
            attributes.push(attribute.clone());
        }
    }
    if indices.len() == original_schema.attributes.len() {
        (None, original_schema)
    } else {
        (
            Some(indices),
            RelationSchema {
                attributes,
                metadata: original_schema.metadata,
            },
        )
    }
}

fn record_filter_residual(
    graph: &mut PlanGraph,
    filter_relation: Option<RelationId>,
    residuals: &[ExpressionId],
    boolean_type: DataTypeId,
    and_name: SymbolId,
    origin: Origin,
    filter_residual: &mut [Option<Option<ExpressionId>>],
) -> PlanResult<()> {
    let Some(filter_id) = filter_relation else {
        return Ok(());
    };
    let combined = combine_conjuncts(graph, residuals, boolean_type, and_name, origin)?;
    let index = filter_id.0 as usize;
    if index < filter_residual.len() {
        filter_residual[index] = Some(combined);
    }
    Ok(())
}

fn maybe_prune_scan_schema(
    enable_projection_pruning: bool,
    supports_projection: bool,
    original_schema: RelationSchema,
    needed_attributes: &[AttributeId],
) -> (Option<Vec<u32>>, RelationSchema) {
    if !enable_projection_pruning || !supports_projection || needed_attributes.is_empty() {
        return (None, original_schema);
    }
    prune_scan_schema(original_schema, needed_attributes)
}

#[expect(clippy::too_many_arguments)]
fn apply_scan_decision(
    graph: &mut PlanGraph,
    scan: Scan,
    original_schema: RelationSchema,
    origin: Origin,
    decision: ScanReadDecision,
    supports_projection: bool,
    boolean_type: DataTypeId,
    and_name: SymbolId,
    enable_projection_pruning: bool,
    filter_residual: &mut [Option<Option<ExpressionId>>],
) -> PlanResult<RelationId> {
    if decision.filter_statuses.len() != decision.candidate_filters.len()
        || decision.partition_count == 0
    {
        return Err(PlanError::InvalidResponse { origin });
    }
    let (pushed_filters, residuals) =
        partition_pushed_and_residual(graph, &decision, &original_schema)?;
    let needed_attributes = collect_residual_needed_attributes(
        graph,
        decision.required_from_above.clone(),
        residuals.as_slice(),
    )?;
    record_filter_residual(
        graph,
        decision.filter_relation,
        residuals.as_slice(),
        boolean_type,
        and_name,
        origin,
        filter_residual,
    )?;
    let (projection, schema) = maybe_prune_scan_schema(
        enable_projection_pruning,
        supports_projection,
        original_schema,
        needed_attributes.as_slice(),
    );
    graph.append_relation_detached(Relation {
        kind: RelationKind::Scan(Scan {
            site: scan.site,
            source: scan.source,
            snapshot: scan.snapshot,
            read: Deferred::Ready(ScanRead {
                projection,
                pushed_filters,
                partition_count: decision.partition_count,
            }),
        }),
        schema: Deferred::Ready(schema),
        origin,
    })
}

#[expect(clippy::too_many_arguments)]
fn import_one_scan(
    graph: &mut PlanGraph,
    relation_id: RelationId,
    scan: Scan,
    schema: Deferred<RelationSchema>,
    origin: Origin,
    decisions: &[ScanReadDecision],
    boolean_type: DataTypeId,
    and_name: SymbolId,
    enable_projection_pruning: bool,
    filter_residual: &mut [Option<Option<ExpressionId>>],
) -> PlanResult<RelationId> {
    let Deferred::Ready(source_id) = scan.source else {
        return Err(PlanError::UnresolvedSource { origin });
    };
    let Deferred::Ready(original_schema) = schema else {
        return Err(PlanError::InvalidStorage { origin });
    };
    let supports_projection = source_supports_projection_pushdown(graph, source_id, origin)?;
    match find_decision(decisions, relation_id, scan.site) {
        Some(decision) => apply_scan_decision(
            graph,
            scan,
            original_schema,
            origin,
            decision,
            supports_projection,
            boolean_type,
            and_name,
            enable_projection_pruning,
            filter_residual,
        ),
        None => {
            if scan.read.is_ready() {
                graph.append_relation_detached(Relation {
                    kind: RelationKind::Scan(scan),
                    schema: Deferred::Ready(original_schema),
                    origin,
                })
            } else {
                Err(PlanError::UnresolvedSource { origin })
            }
        }
    }
}

fn find_decision(
    decisions: &[ScanReadDecision],
    relation_id: RelationId,
    site: SiteId,
) -> Option<ScanReadDecision> {
    for decision in decisions {
        if decision.scan_relation == relation_id && decision.site == site {
            return Some(decision.clone());
        }
    }
    None
}

struct BindSourceSchemaRewriter<'a> {
    source_relation_schema: &'a RelationSchema,
}

impl ExpressionRewriter for BindSourceSchemaRewriter<'_> {
    fn rewrite_node(
        &mut self,
        graph: &mut PlanGraph,
        _id: ExpressionId,
        expression: Expression,
        mapped: &[Option<ExpressionId>],
    ) -> PlanResult<ExpressionId> {
        let origin = expression.origin;
        let kind = match expression.kind {
            ExpressionKind::Literal(typed_value) => ExpressionKind::Literal(typed_value),
            ExpressionKind::Column(column) => match column {
                ColumnReference::Resolved(attribute_id) => {
                    let Some(position) = self.source_relation_schema.position_of(attribute_id)
                    else {
                        return Err(PlanError::UnresolvedColumn { origin });
                    };
                    ExpressionKind::Column(ColumnReference::Bound {
                        attribute: attribute_id,
                        slot: InputSlot {
                            input: InputIndex(0),
                            position,
                        },
                    })
                }
                ColumnReference::Bound { attribute, slot } => {
                    ExpressionKind::Column(ColumnReference::Bound { attribute, slot })
                }
                ColumnReference::Unresolved(_) => {
                    return Err(PlanError::UnresolvedColumn { origin });
                }
            },
            ExpressionKind::Unary { op, expr: child } => ExpressionKind::Unary {
                op,
                expr: lookup_mapped_expression(mapped, child, origin)?,
            },
            ExpressionKind::Binary { op, left, right } => ExpressionKind::Binary {
                op,
                left: lookup_mapped_expression(mapped, left, origin)?,
                right: lookup_mapped_expression(mapped, right, origin)?,
            },
            ExpressionKind::Cast(cast) => ExpressionKind::Cast(CastExpression {
                expr: lookup_mapped_expression(mapped, cast.expr, origin)?,
                target_type: cast.target_type,
                naming: cast.naming,
                is_try: cast.is_try,
            }),
            ExpressionKind::FunctionCall(call) => {
                let arguments = remap_call_arguments(call.arguments.as_slice(), mapped, origin)?;
                ExpressionKind::FunctionCall(FunctionCall {
                    site: call.site,
                    function: call.function,
                    arguments,
                })
            }
            ExpressionKind::Alias(_) | ExpressionKind::Between(_) => {
                return Err(PlanError::ConstraintViolation { origin });
            }
        };
        graph.append_expression(Expression {
            kind,
            field: expression.field,
            properties: expression.properties,
            origin,
        })
    }
}

/// Rewrites an expression tree so every column reference is bound to its position in the full
/// scan source schema before projection pruning removes exact-filter-only columns.
fn bind_expression_to_source_schema(
    graph: &mut PlanGraph,
    root: ExpressionId,
    source_relation_schema: &RelationSchema,
) -> PlanResult<ExpressionId> {
    let mut rewriter = BindSourceSchemaRewriter {
        source_relation_schema,
    };
    rewrite_expression(graph, root, false, &mut rewriter)
}
