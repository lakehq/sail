// SPDX-License-Identifier: Apache-2.0

use alloc::vec;
use alloc::vec::Vec;

use sail_plan_core::error::{PlanError, PlanResult};
use sail_plan_core::graph::{
    Attribute, AttributeId, ColumnReference, CommandKind, DataType, DataTypeId, Deferred,
    Expression, ExpressionId, ExpressionKind, Field, Filter, InputIndex, InputSlot, JoinKind,
    Origin, PlanGraph, PlanRoot, Project, PushedFilter, Relation, RelationId, RelationKind,
    RelationSchema, RepartitionKind, Scan, ScanRead, SelectItem, SiteId, SnapshotId, SourceId,
    SymbolId,
};
use sail_plan_core::rewrite::{
    ExpressionRewriter, RelationRewriter, collect_referenced_attributes, combine_conjuncts,
    is_pure_total_expression, push_unique_attributes, require_mapped_relation, rewrite_expression,
    rewrite_relations, split_conjuncts,
};
use sail_plan_macro::rule;

use crate::logical::helpers::{
    expr_contains_subquery_or_outer, rebuild_analyzed_expression, remap_relation_children,
};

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
    pub statistics: sail_plan_core::graph::ScanStatistics,
    pub is_file_scan: bool,
    pub supports_limit_pushdown: bool,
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
                let command_index = command_id.0 as usize;
                if command_index >= visited_commands.len() || visited_commands[command_index] {
                    done = true;
                    continue;
                }
                visited_commands[command_index] = true;
                let Some(command) = graph.command(command_id) else {
                    done = true;
                    continue;
                };
                if let CommandKind::Explain(explain) = &command.kind {
                    current = explain.target;
                } else {
                    let mut inputs = Vec::new();
                    command.push_input_relations(&mut inputs);
                    for input in inputs {
                        seed_relation_demand(graph, input, demanded);
                    }
                    done = true;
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
        let origin = relation.origin;
        let schema = relation.schema;
        let kind = match relation.kind.into_scan() {
            Ok(scan) => return self.import_scan(graph, id, scan, schema, origin),
            Err(kind) => kind,
        };
        let kind = match kind.into_filter() {
            Ok(filter) => {
                let mapped_input = require_mapped_relation(mapped, filter.input, origin)?;
                let child_schema = graph.require_relation_schema(mapped_input, origin)?.clone();
                let override_predicate = self.filter_residual[index];
                return match override_predicate {
                    Some(None) => Ok(mapped_input),
                    Some(Some(residual_predicate)) => graph.add_relation_detached(Relation {
                        kind: RelationKind::Filter(Filter {
                            input: mapped_input,
                            predicate: residual_predicate,
                        }),
                        schema: Deferred::Ready(child_schema),
                        origin,
                    }),
                    None => graph.add_relation_detached(Relation {
                        kind: RelationKind::Filter(Filter {
                            input: mapped_input,
                            predicate: filter.predicate,
                        }),
                        schema: Deferred::Ready(child_schema),
                        origin,
                    }),
                };
            }
            Err(kind) => kind,
        };
        let kind = match kind.into_project() {
            Ok(project) => {
                let mapped_input = require_mapped_relation(mapped, project.input, origin)?;
                return graph.add_relation_detached(Relation {
                    kind: RelationKind::Project(Project {
                        input: mapped_input,
                        items: project.items,
                    }),
                    schema,
                    origin,
                });
            }
            Err(kind) => kind,
        };
        let synced = sync_pruned_relation_schema(
            graph,
            Relation {
                kind,
                schema,
                origin,
            },
            mapped,
        )?;
        remap_relation_children(graph, id, synced, mapped)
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
                    limit: None,
                    statistics: decision.statistics,
                    is_file_scan: decision.is_file_scan,
                    wrap_input_file_metadata: false,
                    optimize_row_group_partitions: false,
                    supports_limit_pushdown: decision.supports_limit_pushdown,
                    output_ordering: Vec::new(),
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
        if let Some(column) = expression.kind.as_column() {
            let bound = match column {
                ColumnReference::Resolved(attribute_id) => {
                    let Some(position) = self.source_relation_schema.find_position(*attribute_id)
                    else {
                        return Err(PlanError::UnresolvedColumn { origin });
                    };
                    ColumnReference::Bound {
                        attribute: *attribute_id,
                        slot: InputSlot {
                            input: InputIndex(0),
                            position,
                        },
                    }
                }
                ColumnReference::Bound { attribute, slot } => ColumnReference::Bound {
                    attribute: *attribute,
                    slot: *slot,
                },
                ColumnReference::Unresolved(_) => {
                    return Err(PlanError::UnresolvedColumn { origin });
                }
            };
            return graph.add_expression(Expression {
                kind: ExpressionKind::Column(bound),
                field: expression.field,
                properties: expression.properties,
                origin,
            });
        }
        rebuild_analyzed_expression(graph, expression, mapped)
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

fn bump_parent_count(parent_count: &mut [u32], idx: usize) {
    if idx < parent_count.len() {
        let next = parent_count[idx].saturating_add(1);
        parent_count[idx] = next;
    }
}

fn propagate_join_demand(
    graph: &PlanGraph,
    join: &sail_plan_core::graph::Join,
    current_demand: Vec<AttributeId>,
    parent_count: &mut [u32],
    demanded: &mut [Vec<AttributeId>],
) -> PlanResult<()> {
    let left_idx = join.left.0 as usize;
    let right_idx = join.right.0 as usize;
    bump_parent_count(parent_count, left_idx);
    bump_parent_count(parent_count, right_idx);
    let mut join_needed = current_demand;
    if let Deferred::Ready(ref cond) = join.condition {
        collect_join_equi_key_refs(graph, cond.equi_keys.as_slice(), &mut join_needed)?;
        if let Some(f) = cond.filter {
            let f_refs = collect_referenced_attributes(graph, f)?;
            push_unique_attributes(&mut join_needed, f_refs.as_slice());
        }
    }
    if left_idx < demanded.len()
        && let Some(left_schema) = graph.relation_schema(join.left)
    {
        let filtered = filter_attrs_in_schema(left_schema, join_needed.as_slice());
        push_unique_attributes(&mut demanded[left_idx], filtered.as_slice());
    }
    if right_idx < demanded.len()
        && let Some(right_schema) = graph.relation_schema(join.right)
    {
        let filtered = filter_attrs_in_schema(right_schema, join_needed.as_slice());
        push_unique_attributes(&mut demanded[right_idx], filtered.as_slice());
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
        RelationKind::Cooperative(coop) => {
            let input_index = coop.input.0 as usize;
            if input_index < parent_count.len() {
                parent_count[input_index] = parent_count[input_index].saturating_add(1);
            }
            if input_index < demanded.len() {
                push_unique_attributes(&mut demanded[input_index], current_demand.as_slice());
            }
        }
        RelationKind::Sort(sort) => {
            let input_index = sort.input.0 as usize;
            if input_index < parent_count.len() {
                parent_count[input_index] = parent_count[input_index].saturating_add(1);
            }
            if input_index < demanded.len() {
                push_unique_attributes(&mut demanded[input_index], current_demand.as_slice());
                collect_sort_order_refs(graph, sort.order.as_slice(), &mut demanded[input_index])?;
            }
        }
        RelationKind::Limit(limit) => {
            let input_index = limit.input.0 as usize;
            if input_index < parent_count.len() {
                parent_count[input_index] = parent_count[input_index].saturating_add(1);
            }
            if input_index < demanded.len() {
                push_unique_attributes(&mut demanded[input_index], current_demand.as_slice());
            }
        }
        RelationKind::Sample(sample) => {
            let input_index = sample.input.0 as usize;
            if input_index < parent_count.len() {
                parent_count[input_index] = parent_count[input_index].saturating_add(1);
            }
            if input_index < demanded.len() {
                push_unique_attributes(&mut demanded[input_index], current_demand.as_slice());
            }
        }
        RelationKind::SeededRandom(node) => {
            let input_index = node.input.0 as usize;
            if input_index < parent_count.len() {
                parent_count[input_index] = parent_count[input_index].saturating_add(1);
            }
            if input_index < demanded.len() {
                propagate_seeded_random_demand(
                    graph,
                    node,
                    &relation.schema,
                    current_demand.as_slice(),
                    &mut demanded[input_index],
                )?;
            }
        }
        RelationKind::Repartition(rep) => {
            let input_index = rep.input.0 as usize;
            if input_index < parent_count.len() {
                parent_count[input_index] = parent_count[input_index].saturating_add(1);
            }
            if input_index < demanded.len() {
                push_unique_attributes(&mut demanded[input_index], current_demand.as_slice());
                match &rep.kind {
                    RepartitionKind::Hash(keys) | RepartitionKind::KeyDistribution(keys) => {
                        collect_expr_list_refs(graph, keys.as_slice(), &mut demanded[input_index])?;
                    }
                    RepartitionKind::OptimizerHash { keys, .. } => {
                        collect_expr_list_refs(graph, keys.as_slice(), &mut demanded[input_index])?;
                    }
                    RepartitionKind::Range { order }
                    | RepartitionKind::SortPreservingMerge { order, .. } => {
                        collect_sort_order_refs(
                            graph,
                            order.as_slice(),
                            &mut demanded[input_index],
                        )?;
                    }
                    _ => {}
                }
            }
        }
        RelationKind::Aggregate(agg) => {
            let input_index = agg.input.0 as usize;
            if input_index < parent_count.len() {
                parent_count[input_index] = parent_count[input_index].saturating_add(1);
            }
            if input_index < demanded.len() {
                collect_expr_list_refs(graph, agg.grouping.as_slice(), &mut demanded[input_index])?;
                collect_expr_list_refs(
                    graph,
                    agg.aggregates.as_slice(),
                    &mut demanded[input_index],
                )?;
                if let Some(having) = agg.having {
                    let refs = collect_referenced_attributes(graph, having)?;
                    push_unique_attributes(&mut demanded[input_index], refs.as_slice());
                }
            }
        }
        RelationKind::Window(window) => {
            let input_index = window.input.0 as usize;
            if input_index < parent_count.len() {
                parent_count[input_index] = parent_count[input_index].saturating_add(1);
            }
            if input_index < demanded.len() {
                push_unique_attributes(&mut demanded[input_index], current_demand.as_slice());
                collect_window_item_refs(
                    graph,
                    window.items.as_slice(),
                    &mut demanded[input_index],
                )?;
            }
        }
        RelationKind::Join(join) if join.join_data_type.is_none() => {
            propagate_join_demand(graph, join, current_demand, parent_count, demanded)?;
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

fn collect_sort_order_refs(
    graph: &PlanGraph,
    orders: &[sail_plan_core::graph::SortOrderExpression],
    target: &mut Vec<AttributeId>,
) -> PlanResult<()> {
    let mut k = 0usize;
    while k < orders.len() {
        let refs = collect_referenced_attributes(graph, orders[k].expression)?;
        push_unique_attributes(target, refs.as_slice());
        k += 1;
    }
    Ok(())
}

fn collect_window_item_refs(
    graph: &PlanGraph,
    items: &[sail_plan_core::graph::WindowItem],
    target: &mut Vec<AttributeId>,
) -> PlanResult<()> {
    let mut k = 0usize;
    while k < items.len() {
        let refs = collect_referenced_attributes(graph, items[k].expression)?;
        push_unique_attributes(target, refs.as_slice());
        k += 1;
    }
    Ok(())
}

fn collect_join_equi_key_refs(
    graph: &PlanGraph,
    keys: &[sail_plan_core::graph::JoinKeyPair],
    target: &mut Vec<AttributeId>,
) -> PlanResult<()> {
    let mut k = 0usize;
    while k < keys.len() {
        let l_refs = collect_referenced_attributes(graph, keys[k].left)?;
        push_unique_attributes(target, l_refs.as_slice());
        let r_refs = collect_referenced_attributes(graph, keys[k].right)?;
        push_unique_attributes(target, r_refs.as_slice());
        k += 1;
    }
    Ok(())
}

fn collect_expr_list_refs(
    graph: &PlanGraph,
    exprs: &[ExpressionId],
    out: &mut Vec<AttributeId>,
) -> PlanResult<()> {
    let mut i = 0usize;
    while i < exprs.len() {
        let refs = collect_referenced_attributes(graph, exprs[i])?;
        push_unique_attributes(out, refs.as_slice());
        i += 1;
    }
    Ok(())
}

fn filter_attrs_in_schema(schema: &RelationSchema, attrs: &[AttributeId]) -> Vec<AttributeId> {
    let mut out = Vec::new();
    let mut i = 0usize;
    while i < attrs.len() {
        if schema.find_position(attrs[i]).is_some() {
            out.push(attrs[i]);
        }
        i += 1;
    }
    out
}

fn append_attrs_with_nullability(
    out: &mut Vec<Attribute>,
    attrs: &[Attribute],
    force_nullable: bool,
) {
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

fn rebuild_join_pruned_schema(
    kind: JoinKind,
    left_schema: &RelationSchema,
    right_schema: &RelationSchema,
    old_schema: &RelationSchema,
) -> RelationSchema {
    let mut attrs = Vec::new();
    match kind {
        JoinKind::LeftSemi | JoinKind::LeftAnti => {
            append_attrs_with_nullability(&mut attrs, left_schema.attributes.as_slice(), false);
        }
        JoinKind::RightSemi | JoinKind::RightAnti => {
            append_attrs_with_nullability(&mut attrs, right_schema.attributes.as_slice(), false);
        }
        JoinKind::LeftMark => {
            append_attrs_with_nullability(&mut attrs, left_schema.attributes.as_slice(), false);
            if let Some(mark) = old_schema.attributes.last() {
                attrs.push(mark.clone());
            }
        }
        JoinKind::RightMark => {
            append_attrs_with_nullability(&mut attrs, right_schema.attributes.as_slice(), false);
            if let Some(mark) = old_schema.attributes.last() {
                attrs.push(mark.clone());
            }
        }
        _ => {
            let left_null = matches!(kind, JoinKind::RightOuter | JoinKind::FullOuter);
            let right_null = matches!(kind, JoinKind::LeftOuter | JoinKind::FullOuter);
            append_attrs_with_nullability(&mut attrs, left_schema.attributes.as_slice(), left_null);
            append_attrs_with_nullability(
                &mut attrs,
                right_schema.attributes.as_slice(),
                right_null,
            );
        }
    }
    RelationSchema {
        attributes: attrs,
        metadata: old_schema.metadata.clone(),
    }
}

fn attr_slice_contains_id(slice: &[AttributeId], target: AttributeId) -> bool {
    let mut i = 0usize;
    while i < slice.len() {
        if slice[i].0 == target.0 {
            return true;
        }
        i += 1;
    }
    false
}

fn propagate_seeded_random_demand(
    graph: &PlanGraph,
    node: &sail_plan_core::graph::SeededRandom,
    rel_schema_deferred: &Deferred<RelationSchema, ()>,
    current_demand: &[AttributeId],
    child_demanded: &mut Vec<AttributeId>,
) -> PlanResult<()> {
    let Some(child_schema) = graph.relation_schema(node.input) else {
        return Ok(());
    };
    let mut i = 0usize;
    while i < current_demand.len() {
        let attr_id = current_demand[i];
        if child_schema.find_attribute(attr_id).is_some() {
            push_unique_attributes(child_demanded, &[attr_id]);
        }
        i += 1;
    }
    let Deferred::Ready(rel_schema) = rel_schema_deferred else {
        return Ok(());
    };
    let appended = node.columns.len();
    let prefix_len = rel_schema.attributes.len().saturating_sub(appended);
    let demand_empty = current_demand.is_empty();
    let mut c = 0usize;
    while c < appended {
        let attr_id = rel_schema.attributes[prefix_len + c].id;
        let in_demand = attr_slice_contains_id(current_demand, attr_id);
        if demand_empty | in_demand {
            let refs = collect_referenced_attributes(graph, node.columns[c].expression)?;
            push_unique_attributes(child_demanded, refs.as_slice());
        }
        c += 1;
    }
    Ok(())
}

fn build_synced_schema(
    graph: &PlanGraph,
    child_id: RelationId,
    old_schema: &RelationSchema,
) -> Option<RelationSchema> {
    let cs = graph.relation_schema(child_id)?;
    Some(RelationSchema {
        attributes: cs.attributes.clone(),
        metadata: old_schema.metadata.clone(),
    })
}

fn sync_pruned_relation_schema(
    graph: &PlanGraph,
    mut relation: Relation,
    mapped: &[Option<RelationId>],
) -> PlanResult<Relation> {
    let origin = relation.origin;
    let Deferred::Ready(ref old_schema) = relation.schema else {
        return Ok(relation);
    };
    let updated_schema = match &relation.kind {
        RelationKind::SubqueryAlias(a) => {
            let m = require_mapped_relation(mapped, a.input, origin)?;
            build_synced_schema(graph, m, old_schema)
        }
        RelationKind::Sort(s) => {
            let m = require_mapped_relation(mapped, s.input, origin)?;
            build_synced_schema(graph, m, old_schema)
        }
        RelationKind::Limit(l) => {
            let m = require_mapped_relation(mapped, l.input, origin)?;
            build_synced_schema(graph, m, old_schema)
        }
        RelationKind::Sample(s) => {
            let m = require_mapped_relation(mapped, s.input, origin)?;
            build_synced_schema(graph, m, old_schema)
        }
        RelationKind::SeededRandom(sr) => {
            let m = require_mapped_relation(mapped, sr.input, origin)?;
            if old_schema.attributes.len() >= sr.columns.len()
                && let Some(cs) = graph.relation_schema(m)
            {
                let old_base = old_schema.attributes.len() - sr.columns.len();
                let mut attrs = cs.attributes.clone();
                let mut i = 0usize;
                while i < sr.columns.len() {
                    attrs.push(old_schema.attributes[old_base + i].clone());
                    i += 1;
                }
                Some(RelationSchema {
                    attributes: attrs,
                    metadata: old_schema.metadata.clone(),
                })
            } else {
                None
            }
        }
        RelationKind::Repartition(r) => {
            let m = require_mapped_relation(mapped, r.input, origin)?;
            build_synced_schema(graph, m, old_schema)
        }
        RelationKind::Cooperative(c) => {
            let m = require_mapped_relation(mapped, c.input, origin)?;
            build_synced_schema(graph, m, old_schema)
        }
        RelationKind::Window(w) => {
            let m = require_mapped_relation(mapped, w.input, origin)?;
            if old_schema.attributes.len() >= w.items.len()
                && let Some(cs) = graph.relation_schema(m)
            {
                let old_base = old_schema.attributes.len() - w.items.len();
                let mut attrs = cs.attributes.clone();
                let mut i = 0usize;
                while i < w.items.len() {
                    attrs.push(old_schema.attributes[old_base + i].clone());
                    i += 1;
                }
                Some(RelationSchema {
                    attributes: attrs,
                    metadata: old_schema.metadata.clone(),
                })
            } else {
                None
            }
        }
        RelationKind::Join(j) if j.join_data_type.is_none() => {
            let ml = require_mapped_relation(mapped, j.left, origin)?;
            let mr = require_mapped_relation(mapped, j.right, origin)?;
            #[expect(clippy::manual_map)]
            if let Some(ls) = graph.relation_schema(ml) {
                if let Some(rs) = graph.relation_schema(mr) {
                    Some(rebuild_join_pruned_schema(j.kind, ls, rs, old_schema))
                } else {
                    None
                }
            } else {
                None
            }
        }
        _ => None,
    };
    if let Some(new_schema) = updated_schema {
        relation.schema = Deferred::Ready(new_schema);
    }
    Ok(relation)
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

fn is_conjunct_non_volatile(graph: &PlanGraph, conjunct: ExpressionId) -> bool {
    let Some(expr) = graph.expression(conjunct) else {
        return false;
    };
    match &expr.properties {
        Deferred::Ready(p) => !p.volatile,
        Deferred::Pending(_) => false,
    }
}

fn classify_conjuncts(
    graph: &PlanGraph,
    conjuncts: &[ExpressionId],
) -> (Vec<ExpressionId>, Vec<ExpressionId>) {
    let enable_pushdown = graph.context().planning.enable_filter_pushdown;
    let single_conjunct = conjuncts.len() == 1;
    let mut candidate_filters = Vec::new();
    let mut non_pushable_filters = Vec::new();
    let mut i = 0usize;
    while i < conjuncts.len() {
        let conjunct = conjuncts[i];
        let non_volatile = is_conjunct_non_volatile(graph, conjunct);
        let no_subquery = !expr_contains_subquery_or_outer(graph, conjunct);
        let pure_total = is_pure_total_expression(graph, conjunct);
        if enable_pushdown && no_subquery && (pure_total || (single_conjunct && non_volatile)) {
            candidate_filters.push(conjunct);
        } else {
            non_pushable_filters.push(conjunct);
        }
        i += 1;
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
    if !enable_projection_pruning || !supports_projection {
        return (None, original_schema);
    }
    if needed_attributes.is_empty() {
        if original_schema.attributes.is_empty() {
            return (None, original_schema);
        }
        return (
            Some(Vec::new()),
            RelationSchema {
                attributes: Vec::new(),
                metadata: original_schema.metadata,
            },
        );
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
