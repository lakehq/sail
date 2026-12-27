// SPDX-License-Identifier: Apache-2.0

use alloc::vec;
use alloc::vec::Vec;

use sail_plan_core::error::{PlanError, PlanResult};
use sail_plan_core::graph::{
    AttributeId, ColumnReference, CommandKind, DataType, DataTypeId, Deferred, Expression,
    ExpressionId, ExpressionKind, Filter, InputIndex, InputSlot, Origin, PlanGraph, PlanRoot,
    Project, PushedFilter, Relation, RelationId, RelationKind, RelationSchema, Scan, ScanRead,
    SelectItem, SiteId, SnapshotId, SourceId, SymbolId,
};
use sail_plan_core::rewrite::{
    ExpressionRewriter, RelationRewriter, collect_referenced_attributes, combine_conjuncts,
    is_pure_total_expression, push_unique_attributes, require_mapped_relation, rewrite_expression,
    rewrite_relations, split_conjuncts,
};
use sail_plan_macro::rule;

use crate::logical::helpers::{rebuild_analyzed_expression, remap_relation_children};

/// Provider pushdown classification for one candidate filter conjunct.
#[derive(Clone, Copy)]
#[cfg_attr(not(lean), derive(Debug, PartialEq, Eq))]
pub enum FilterPushdownStatus {
    Exact,
    Inexact,
    Unsupported,
}

/// Candidate scan read description collected before asking the service provider.
#[cfg_attr(not(lean), derive(Debug, Clone, PartialEq, Eq))]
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
#[derive(Clone)]
#[cfg_attr(not(lean), derive(Debug, PartialEq, Eq))]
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

/// Imports validated scan read decisions (`Exact`, `Inexact`, `Unsupported` pushdown and projection
/// pruning) into the graph, establishing `SourcesPrepared`.
#[rule(
    method = run,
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
    fn run(&self, mut graph: PlanGraph) -> PlanResult<PlanGraph> {
        let original_count = graph.relations().len();
        let boolean_type = graph.add_data_type(DataType::Boolean)?;
        let and_name = graph.intern_symbol("and")?;
        let enable_projection_pruning = graph.context().planning.enable_projection_pruning;
        let mut rewriter = ImportScanReadsRelationRewriter {
            decisions: self.decisions.as_slice(),
            boolean_type,
            and_name,
            enable_projection_pruning,
            filter_residual: vec![None; original_count],
        };
        rewrite_relations(graph, &mut rewriter)
    }
}

/// Collects pending scan read candidates along with pushable filter conjuncts and column demand.
pub fn collect_scan_read_candidates(graph: &PlanGraph) -> PlanResult<Vec<ScanReadCandidate>> {
    if !graph.is_valid_storage() {
        return Err(PlanError::InvalidStorage {
            origin: Origin::none(),
        });
    }
    let relation_count = graph.relations().len();
    let reachable = graph.reachable_relations();

    let mut parent_count = vec![0u32; relation_count];
    let mut demanded = vec![Vec::new(); relation_count];

    seed_root_demand(graph, graph.root(), demanded.as_mut_slice());

    propagate_demand(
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

    collect_candidates(
        graph,
        relation_count,
        reachable.as_slice(),
        scan_filter.as_slice(),
        demanded.as_slice(),
    )
}

fn seed_relation_demand(graph: &PlanGraph, rel_id: RelationId, demanded: &mut [Vec<AttributeId>]) {
    let idx = rel_id.0 as usize;
    if idx < demanded.len()
        && let Some(schema) = graph.relation_schema(rel_id)
    {
        demanded[idx] = collect_schema_attribute_ids(schema);
    }
}

fn seed_root_demand(graph: &PlanGraph, root: PlanRoot, demanded: &mut [Vec<AttributeId>]) {
    let mut current = root;
    let mut visited_commands = vec![false; graph.commands().len()];
    let mut done = false;
    while !done {
        match current {
            PlanRoot::Relation(root_id) => {
                seed_relation_demand(graph, root_id, demanded);
                done = true;
            }
            PlanRoot::Command(command_id) => {
                let cmd_idx = command_id.0 as usize;
                if cmd_idx >= visited_commands.len() || visited_commands[cmd_idx] {
                    done = true;
                } else {
                    visited_commands[cmd_idx] = true;
                    if let Some(command) = graph.command(command_id) {
                        match &command.kind {
                            CommandKind::Explain { target } => {
                                current = *target;
                            }
                            CommandKind::ShowString { input, .. }
                            | CommandKind::HtmlString { input, .. } => {
                                seed_relation_demand(graph, *input, demanded);
                                done = true;
                            }
                            CommandKind::Action { inputs, .. } => {
                                for &input in inputs {
                                    seed_relation_demand(graph, input, demanded);
                                }
                                done = true;
                            }
                            CommandKind::Dml(dml) => {
                                let mut inputs = Vec::new();
                                dml.push_input_relations(&mut inputs);
                                for input in inputs {
                                    seed_relation_demand(graph, input, demanded);
                                }
                                done = true;
                            }
                            CommandKind::Noop => {
                                done = true;
                            }
                        }
                    } else {
                        done = true;
                    }
                }
            }
        }
    }
}

struct ImportScanReadsRelationRewriter<'a> {
    decisions: &'a [ScanReadDecision],
    boolean_type: DataTypeId,
    and_name: SymbolId,
    enable_projection_pruning: bool,
    filter_residual: Vec<Option<Option<ExpressionId>>>,
}

impl RelationRewriter for ImportScanReadsRelationRewriter<'_> {
    fn rewrite(
        &mut self,
        graph: &mut PlanGraph,
        id: RelationId,
        relation: Relation,
        mapped: &[Option<RelationId>],
    ) -> PlanResult<RelationId> {
        let index = id.0 as usize;
        match relation.kind {
            RelationKind::Scan(scan) => {
                self.import_scan(graph, id, scan, relation.schema, relation.origin)
            }
            RelationKind::Filter(filter) => {
                let mapped_input = require_mapped_relation(mapped, filter.input, relation.origin)?;
                let child_schema = graph
                    .require_relation_schema(mapped_input, relation.origin)?
                    .clone();
                let override_predicate = self.filter_residual[index];
                match override_predicate {
                    Some(None) => Ok(mapped_input),
                    Some(Some(residual_predicate)) => graph.add_relation_detached(Relation {
                        kind: RelationKind::Filter(Filter {
                            input: mapped_input,
                            predicate: residual_predicate,
                        }),
                        schema: Deferred::Ready(child_schema),
                        origin: relation.origin,
                    }),
                    None => graph.add_relation_detached(Relation {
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
                let mapped_input = require_mapped_relation(mapped, project.input, relation.origin)?;
                graph.add_relation_detached(Relation {
                    kind: RelationKind::Project(Project {
                        input: mapped_input,
                        items: project.items,
                    }),
                    schema: relation.schema,
                    origin: relation.origin,
                })
            }
            _ => remap_relation_children(graph, id, relation, mapped),
        }
    }
}

impl ImportScanReadsRelationRewriter<'_> {
    fn import_scan(
        &mut self,
        graph: &mut PlanGraph,
        id: RelationId,
        scan: Scan,
        schema: Deferred<RelationSchema>,
        origin: Origin,
    ) -> PlanResult<RelationId> {
        let Deferred::Ready(source_id) = scan.source else {
            return Err(PlanError::UnresolvedSource { origin });
        };
        let Deferred::Ready(original_schema) = schema else {
            return Err(PlanError::InvalidStorage { origin });
        };
        let supports_projection = has_projection_pushdown_support(graph, source_id, origin)?;
        match find_decision(self.decisions, id, scan.site) {
            Some(decision) => self.apply_scan_decision(
                graph,
                scan,
                original_schema,
                origin,
                decision,
                supports_projection,
            ),
            None => {
                if scan.read.is_ready() {
                    graph.add_relation_detached(Relation {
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

    fn apply_scan_decision(
        &mut self,
        graph: &mut PlanGraph,
        scan: Scan,
        original_schema: RelationSchema,
        origin: Origin,
        decision: ScanReadDecision,
        supports_projection: bool,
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
        self.record_filter_residual(
            graph,
            decision.filter_relation,
            residuals.as_slice(),
            origin,
        )?;
        let (projection, schema) = maybe_prune_scan_schema(
            self.enable_projection_pruning,
            supports_projection,
            original_schema,
            needed_attributes.as_slice(),
        );
        graph.add_relation_detached(Relation {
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

    fn record_filter_residual(
        &mut self,
        graph: &mut PlanGraph,
        filter_relation: Option<RelationId>,
        residuals: &[ExpressionId],
        origin: Origin,
    ) -> PlanResult<()> {
        let Some(filter_id) = filter_relation else {
            return Ok(());
        };
        let combined =
            combine_conjuncts(graph, residuals, self.boolean_type, self.and_name, origin)?;
        let index = filter_id.0 as usize;
        if index < self.filter_residual.len() {
            self.filter_residual[index] = Some(combined);
        }
        Ok(())
    }
}

struct ImportScanReadsExpressionRewriter<'a> {
    source_relation_schema: &'a RelationSchema,
}

impl ExpressionRewriter for ImportScanReadsExpressionRewriter<'_> {
    fn rewrite(
        &mut self,
        graph: &mut PlanGraph,
        _id: ExpressionId,
        expression: Expression,
        mapped: &[Option<ExpressionId>],
    ) -> PlanResult<ExpressionId> {
        let origin = expression.origin;
        match expression.kind {
            ExpressionKind::Column(column) => {
                let bound = match column {
                    ColumnReference::Resolved(attribute_id) => {
                        let Some(position) =
                            self.source_relation_schema.find_position(attribute_id)
                        else {
                            return Err(PlanError::UnresolvedColumn { origin });
                        };
                        ColumnReference::Bound {
                            attribute: attribute_id,
                            slot: InputSlot {
                                input: InputIndex(0),
                                position,
                            },
                        }
                    }
                    ColumnReference::Bound { attribute, slot } => {
                        ColumnReference::Bound { attribute, slot }
                    }
                    ColumnReference::Unresolved(_) => {
                        return Err(PlanError::UnresolvedColumn { origin });
                    }
                };
                graph.add_expression(Expression {
                    kind: ExpressionKind::Column(bound),
                    field: expression.field,
                    properties: expression.properties,
                    origin,
                })
            }
            _ => rebuild_analyzed_expression(graph, expression, mapped),
        }
    }
}

fn collect_schema_attribute_ids(schema: &RelationSchema) -> Vec<AttributeId> {
    let mut attributes = Vec::with_capacity(schema.attributes.len());
    for attribute in &schema.attributes {
        attributes.push(attribute.id);
    }
    attributes
}

fn propagate_demand(
    graph: &PlanGraph,
    relation_count: usize,
    reachable: &[bool],
    parent_count: &mut [u32],
    demanded: &mut [Vec<AttributeId>],
) -> PlanResult<()> {
    for i in 0..relation_count {
        let relation_index = relation_count - 1 - i;
        if relation_index < reachable.len() && reachable[relation_index] {
            propagate_relation_demand(graph, relation_index, parent_count, demanded)?;
        }
    }
    Ok(())
}

fn propagate_relation_demand(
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
        RelationKind::Scan(_)
        | RelationKind::Values(_)
        | RelationKind::Range(_)
        | RelationKind::LocalRelation(_)
        | RelationKind::Empty(_)
        | RelationKind::FragmentInput(_) => {}
        _ => {
            let mut inputs = Vec::new();
            relation.kind.push_inputs(&mut inputs);
            demand_all_inputs(graph, inputs.as_slice(), parent_count, demanded);
        }
    }
    Ok(())
}

fn demand_all_inputs(
    graph: &PlanGraph,
    inputs: &[RelationId],
    parent_count: &mut [u32],
    demanded: &mut [Vec<AttributeId>],
) {
    for &input_id in inputs {
        let input_index = input_id.0 as usize;
        if input_index < parent_count.len() {
            parent_count[input_index] = parent_count[input_index].saturating_add(1);
        }
        if input_index < demanded.len()
            && let Some(schema) = graph.relation_schema(input_id)
        {
            let all_ids = collect_schema_attribute_ids(schema);
            push_unique_attributes(&mut demanded[input_index], all_ids.as_slice());
        }
    }
}

fn collect_project_item_references(
    graph: &PlanGraph,
    items: &[SelectItem],
) -> PlanResult<Vec<AttributeId>> {
    let mut needed = Vec::new();
    for item in items {
        if let SelectItem::Expression { expression, .. } = item {
            let referenced = collect_referenced_attributes(graph, *expression)?;
            push_unique_attributes(&mut needed, referenced.as_slice());
        }
    }
    Ok(needed)
}

fn find_direct_scan_filters(
    graph: &PlanGraph,
    relation_count: usize,
    reachable: &[bool],
    parent_count: &[u32],
) -> Vec<Option<RelationId>> {
    let mut scan_filter = vec![None; relation_count];
    for i in 0..relation_count {
        if i < reachable.len()
            && reachable[i]
            && let Some(scan_id) = direct_scan_input_of_filter(graph, RelationId(i as u32))
        {
            let scan_index = scan_id.0 as usize;
            if scan_index < parent_count.len() && parent_count[scan_index] == 1 {
                scan_filter[scan_index] = Some(RelationId(i as u32));
            }
        }
    }
    scan_filter
}

fn direct_scan_input_of_filter(graph: &PlanGraph, id: RelationId) -> Option<RelationId> {
    let relation = graph.relation(id)?;
    let RelationKind::Filter(filter) = &relation.kind else {
        return None;
    };
    if is_scan_relation(graph, filter.input) {
        Some(filter.input)
    } else {
        None
    }
}

fn is_scan_relation(graph: &PlanGraph, id: RelationId) -> bool {
    match graph.relation(id) {
        Some(relation) => matches!(relation.kind, RelationKind::Scan(_)),
        None => false,
    }
}

fn collect_candidates(
    graph: &PlanGraph,
    relation_count: usize,
    reachable: &[bool],
    scan_filter: &[Option<RelationId>],
    demanded: &[Vec<AttributeId>],
) -> PlanResult<Vec<ScanReadCandidate>> {
    let mut candidates = Vec::new();
    for i in 0..relation_count {
        if i < reachable.len()
            && reachable[i]
            && let Some(candidate) = collect_scan_read_candidate(graph, i, scan_filter, demanded)?
        {
            candidates.push(candidate);
        }
    }
    Ok(candidates)
}

fn collect_scan_read_candidate(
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
        Some(filter_id) => match filter_predicate(graph, filter_id) {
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

fn filter_predicate(graph: &PlanGraph, id: RelationId) -> Option<ExpressionId> {
    let relation = graph.relation(id)?;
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
    let mut candidate_filters = Vec::new();
    let mut non_pushable_filters = Vec::new();
    for &conjunct in conjuncts {
        if enable_pushdown && is_pure_total_expression(graph, conjunct) {
            candidate_filters.push(conjunct);
        } else {
            non_pushable_filters.push(conjunct);
        }
    }
    (candidate_filters, non_pushable_filters)
}

fn has_projection_pushdown_support(
    graph: &PlanGraph,
    id: SourceId,
    origin: Origin,
) -> PlanResult<bool> {
    let source = graph.require_source(id, origin)?;
    Ok(source.capabilities.supports_projection_pushdown)
}

fn find_decision(
    decisions: &[ScanReadDecision],
    relation_id: RelationId,
    site_id: SiteId,
) -> Option<ScanReadDecision> {
    for decision in decisions {
        if decision.scan_relation == relation_id && decision.site == site_id {
            return Some(decision.clone());
        }
    }
    None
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

fn classify_candidate_filters(
    graph: &mut PlanGraph,
    decision: &ScanReadDecision,
    original_schema: &RelationSchema,
) -> PlanResult<(Vec<PushedFilter>, Vec<ExpressionId>)> {
    let mut pushed = Vec::new();
    let mut residuals = Vec::new();
    for (i, &expression_id) in decision.candidate_filters.iter().enumerate() {
        match decision.filter_statuses[i] {
            FilterPushdownStatus::Exact => {
                let bound =
                    bind_expression_to_source_schema(graph, expression_id, original_schema)?;
                pushed.push(PushedFilter {
                    expression: bound,
                    exact: true,
                });
            }
            FilterPushdownStatus::Inexact => {
                let bound =
                    bind_expression_to_source_schema(graph, expression_id, original_schema)?;
                pushed.push(PushedFilter {
                    expression: bound,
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

fn prune_scan_schema(
    original_schema: RelationSchema,
    needed_attributes: &[AttributeId],
) -> (Option<Vec<u32>>, RelationSchema) {
    let mut indices = Vec::new();
    let mut attributes = Vec::new();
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

/// Rewrites an expression tree so every column reference is bound to its position in the full
/// scan source schema before projection pruning removes exact-filter-only columns.
fn bind_expression_to_source_schema(
    graph: &mut PlanGraph,
    root: ExpressionId,
    source_relation_schema: &RelationSchema,
) -> PlanResult<ExpressionId> {
    let mut rewriter = ImportScanReadsExpressionRewriter {
        source_relation_schema,
    };
    rewrite_expression(graph, root, false, &mut rewriter)
}
