// SPDX-License-Identifier: Apache-2.0

use alloc::vec::Vec;

use sail_plan_core::error::{PlanError, PlanResult};
use sail_plan_core::graph::{
    Aggregate, Command, CommandId, Deferred, Distinct, ExchangeDistribution, ExchangeRead,
    ExchangeWrite, ExpressionId, ExpressionScope, Filter, Generate, Join, JoinCondition, Origin,
    PartitionedTopK, PlanGraph, Project, Relation, RelationId, RelationKind, RelationSchema,
    Repartition, RepartitionKind, Scan, ScanRead, ScopeInput, ScopedExpression, SeededRandom,
    SeededRandomColumn, Sort, Values, WindowRelation,
};
use sail_plan_core::rewrite::{
    RelationRewriter, require_mapped_relation, rewrite_relations,
    rewrite_relations_without_compact, set_mapped_relation_root,
};
use sail_plan_macro::rule;

use crate::logical::helpers::remap_relation_children;
use crate::physical::bind_columns::expression::{
    bind_expression_to_relation, bind_expression_to_two_relations, bind_join_keys,
    bind_key_expressions, bind_project_items, bind_pushed_filters, bind_sort_orders,
    bind_value_rows, bind_window_items,
};
use crate::physical::bind_columns::grouping::build_aggregate_slot_mapping;

/// Last structural rewrite turning every physical column reference into a bound `InputSlot`.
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
        ExchangesValid,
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
        ExchangesValid,
        ColumnSlotsBound,
    ),
    preserves(),
)]
pub struct BindColumns;

impl BindColumns {
    fn run(&self, mut graph: PlanGraph) -> PlanResult<PlanGraph> {
        let cmd_ids = reachable_commands_with_expressions(&graph);
        let mut rewriter = BindColumnsRelationRewriter;
        if !cmd_ids.is_empty() {
            let mapped = rewrite_relations_without_compact(&mut graph, &mut rewriter)?;
            set_mapped_relation_root(&mut graph, mapped.as_slice())?;
            bind_commands_columns(&mut graph, cmd_ids.as_slice())?;
            graph.compact()
        } else {
            rewrite_relations(graph, &mut rewriter)
        }
    }
}

struct BindColumnsRelationRewriter;

impl RelationRewriter for BindColumnsRelationRewriter {
    fn rewrite(
        &mut self,
        graph: &mut PlanGraph,
        id: RelationId,
        relation: Relation,
        mapped: &[Option<RelationId>],
    ) -> PlanResult<RelationId> {
        let origin = relation.origin;
        match relation.kind {
            RelationKind::Scan(scan) => {
                let Deferred::Ready(source_id) = scan.source else {
                    return Err(PlanError::UnresolvedSource { origin });
                };
                let source_schema = graph.require_source(source_id, origin)?.schema.clone();
                let Deferred::Ready(read) = scan.read else {
                    return Err(PlanError::ConstraintViolation { origin });
                };
                let pushed_filters =
                    bind_pushed_filters(graph, read.pushed_filters.as_slice(), &source_schema)?;
                graph.add_relation_detached(Relation {
                    kind: RelationKind::Scan(Scan {
                        site: scan.site,
                        source: scan.source,
                        snapshot: scan.snapshot,
                        read: Deferred::Ready(ScanRead {
                            projection: read.projection,
                            pushed_filters,
                            partition_count: read.partition_count,
                            limit: read.limit,
                            statistics: read.statistics,
                            is_file_scan: read.is_file_scan,
                            wrap_input_file_metadata: read.wrap_input_file_metadata,
                            optimize_row_group_partitions: read.optimize_row_group_partitions,
                            supports_limit_pushdown: read.supports_limit_pushdown,
                            output_ordering: read.output_ordering,
                        }),
                    }),
                    schema: relation.schema,
                    origin,
                })
            }
            RelationKind::Filter(filter) => {
                let mapped_input = require_mapped_relation(mapped, filter.input, origin)?;
                let child_schema = graph.require_relation_schema(mapped_input, origin)?.clone();
                let predicate =
                    bind_expression_to_relation(graph, filter.predicate, &child_schema)?;
                graph.add_relation_detached(Relation {
                    kind: RelationKind::Filter(Filter {
                        input: mapped_input,
                        predicate,
                    }),
                    schema: relation.schema,
                    origin,
                })
            }
            RelationKind::Project(project) => {
                let mapped_input = require_mapped_relation(mapped, project.input, origin)?;
                let child_schema = graph.require_relation_schema(mapped_input, origin)?.clone();
                let items =
                    bind_project_items(graph, project.items.as_slice(), &child_schema, origin)?;
                graph.add_relation_detached(Relation {
                    kind: RelationKind::Project(Project {
                        input: mapped_input,
                        items,
                    }),
                    schema: relation.schema,
                    origin,
                })
            }
            RelationKind::SeededRandom(node) => {
                let mapped_input = require_mapped_relation(mapped, node.input, origin)?;
                let child_schema = graph.require_relation_schema(mapped_input, origin)?.clone();
                let mut columns = Vec::with_capacity(node.columns.len());
                for col in &node.columns {
                    let expr = bind_expression_to_relation(graph, col.expression, &child_schema)?;
                    columns.push(SeededRandomColumn {
                        name: col.name,
                        expression: expr,
                    });
                }
                graph.add_relation_detached(Relation {
                    kind: RelationKind::SeededRandom(SeededRandom {
                        input: mapped_input,
                        columns,
                    }),
                    schema: relation.schema,
                    origin,
                })
            }
            RelationKind::Join(join) => {
                let left = require_mapped_relation(mapped, join.left, origin)?;
                let right = require_mapped_relation(mapped, join.right, origin)?;
                let left_schema = graph.require_relation_schema(left, origin)?.clone();
                let right_schema = graph.require_relation_schema(right, origin)?.clone();
                let Deferred::Ready(cond) = join.condition else {
                    return Err(PlanError::ConstraintViolation { origin });
                };
                let equi_keys = bind_join_keys(
                    graph,
                    cond.equi_keys.as_slice(),
                    &left_schema,
                    &right_schema,
                )?;
                let filter = match cond.filter {
                    Some(f) => Some(bind_expression_to_two_relations(
                        graph,
                        f,
                        &left_schema,
                        &right_schema,
                    )?),
                    None => None,
                };
                graph.add_relation_detached(Relation {
                    kind: RelationKind::Join(Join {
                        left,
                        right,
                        kind: join.kind,
                        condition: Deferred::Ready(JoinCondition {
                            equi_keys,
                            filter,
                            null_aware: cond.null_aware,
                        }),
                        join_data_type: join.join_data_type,
                        strategy: join.strategy,
                    }),
                    schema: relation.schema,
                    origin,
                })
            }
            RelationKind::Aggregate(agg) => {
                let mapped_input = require_mapped_relation(mapped, agg.input, origin)?;
                let child_schema = graph.require_relation_schema(mapped_input, origin)?.clone();
                let grouping = bind_key_expressions(graph, agg.grouping.as_slice(), &child_schema)?;
                let aggregates =
                    bind_key_expressions(graph, agg.aggregates.as_slice(), &child_schema)?;
                let schema_group_count = match &relation.schema {
                    Deferred::Ready(s) if s.attributes.len() >= aggregates.len() => {
                        s.attributes.len() - aggregates.len()
                    }
                    _ => 0,
                };
                let slot_mapping = build_aggregate_slot_mapping(
                    graph,
                    grouping.as_slice(),
                    aggregates.as_slice(),
                    agg.with_grouping_expressions,
                    schema_group_count,
                    origin,
                )?;
                graph.add_relation_detached(Relation {
                    kind: RelationKind::Aggregate(Aggregate {
                        input: mapped_input,
                        grouping,
                        aggregates,
                        aggregate_aliases: agg.aggregate_aliases,
                        having: None,
                        with_grouping_expressions: agg.with_grouping_expressions,
                        mode: agg.mode,
                        limit: agg.limit,
                        slot_mapping: Some(slot_mapping),
                    }),
                    schema: relation.schema,
                    origin,
                })
            }
            RelationKind::Window(window) => {
                let mapped_input = require_mapped_relation(mapped, window.input, origin)?;
                let child_schema = graph.require_relation_schema(mapped_input, origin)?.clone();
                let items = bind_window_items(graph, window.items.as_slice(), &child_schema)?;
                graph.add_relation_detached(Relation {
                    kind: RelationKind::Window(WindowRelation {
                        input: mapped_input,
                        items,
                    }),
                    schema: relation.schema,
                    origin,
                })
            }
            RelationKind::PartitionedTopK(top_k) => {
                let mapped_input = require_mapped_relation(mapped, top_k.input, origin)?;
                let child_schema = graph.require_relation_schema(mapped_input, origin)?.clone();
                let partition_by =
                    bind_key_expressions(graph, top_k.partition_by.as_slice(), &child_schema)?;
                let order_by = bind_sort_orders(graph, top_k.order_by.as_slice(), &child_schema)?;
                graph.add_relation_detached(Relation {
                    kind: RelationKind::PartitionedTopK(PartitionedTopK {
                        input: mapped_input,
                        function: top_k.function,
                        partition_by,
                        order_by,
                        fetch: top_k.fetch,
                        emit_rank_column: top_k.emit_rank_column,
                    }),
                    schema: relation.schema,
                    origin,
                })
            }
            RelationKind::Sort(sort) => {
                let mapped_input = require_mapped_relation(mapped, sort.input, origin)?;
                let child_schema = graph.require_relation_schema(mapped_input, origin)?.clone();
                let order = bind_sort_orders(graph, sort.order.as_slice(), &child_schema)?;
                graph.add_relation_detached(Relation {
                    kind: RelationKind::Sort(Sort {
                        input: mapped_input,
                        order,
                        is_global: sort.is_global,
                        fetch: sort.fetch,
                    }),
                    schema: relation.schema,
                    origin,
                })
            }
            RelationKind::Distinct(distinct) => {
                let mapped_input = require_mapped_relation(mapped, distinct.input, origin)?;
                let on_expressions = match distinct.on_expressions {
                    Some(exprs) => {
                        let child_schema =
                            graph.require_relation_schema(mapped_input, origin)?.clone();
                        Some(bind_key_expressions(
                            graph,
                            exprs.as_slice(),
                            &child_schema,
                        )?)
                    }
                    None => None,
                };
                graph.add_relation_detached(Relation {
                    kind: RelationKind::Distinct(Distinct {
                        input: mapped_input,
                        on_expressions,
                    }),
                    schema: relation.schema,
                    origin,
                })
            }
            RelationKind::Generate(generate) => {
                let mapped_input = require_mapped_relation(mapped, generate.input, origin)?;
                let child_schema = graph.require_relation_schema(mapped_input, origin)?.clone();
                let generator =
                    bind_expression_to_relation(graph, generate.generator, &child_schema)?;
                graph.add_relation_detached(Relation {
                    kind: RelationKind::Generate(Generate {
                        input: mapped_input,
                        generator,
                        outer: generate.outer,
                        qualifier: generate.qualifier,
                        column_names: generate.column_names,
                    }),
                    schema: relation.schema,
                    origin,
                })
            }
            RelationKind::Repartition(rep) => {
                let mapped_input = require_mapped_relation(mapped, rep.input, origin)?;
                let kind = match rep.kind {
                    RepartitionKind::Hash(exprs) => {
                        let child_schema =
                            graph.require_relation_schema(mapped_input, origin)?.clone();
                        RepartitionKind::Hash(bind_key_expressions(
                            graph,
                            exprs.as_slice(),
                            &child_schema,
                        )?)
                    }
                    RepartitionKind::OptimizerHash {
                        keys,
                        preserve_order,
                    } => {
                        let child_schema =
                            graph.require_relation_schema(mapped_input, origin)?.clone();
                        RepartitionKind::OptimizerHash {
                            keys: bind_key_expressions(graph, keys.as_slice(), &child_schema)?,
                            preserve_order,
                        }
                    }
                    RepartitionKind::KeyDistribution(exprs) => {
                        let child_schema =
                            graph.require_relation_schema(mapped_input, origin)?.clone();
                        RepartitionKind::KeyDistribution(bind_key_expressions(
                            graph,
                            exprs.as_slice(),
                            &child_schema,
                        )?)
                    }
                    RepartitionKind::Range { order } => {
                        let child_schema =
                            graph.require_relation_schema(mapped_input, origin)?.clone();
                        RepartitionKind::Range {
                            order: bind_sort_orders(graph, order.as_slice(), &child_schema)?,
                        }
                    }
                    RepartitionKind::SortPreservingMerge { order, fetch } => {
                        let child_schema =
                            graph.require_relation_schema(mapped_input, origin)?.clone();
                        RepartitionKind::SortPreservingMerge {
                            order: bind_sort_orders(graph, order.as_slice(), &child_schema)?,
                            fetch,
                        }
                    }
                    other => other,
                };
                graph.add_relation_detached(Relation {
                    kind: RelationKind::Repartition(Repartition {
                        input: mapped_input,
                        kind,
                        num_partitions: rep.num_partitions,
                    }),
                    schema: relation.schema,
                    origin,
                })
            }
            RelationKind::Values(values) => {
                let empty_schema = RelationSchema::new(Vec::new());
                let rows = bind_value_rows(graph, values.rows.as_slice(), &empty_schema)?;
                graph.add_relation_detached(Relation {
                    kind: RelationKind::Values(Values { rows }),
                    schema: relation.schema,
                    origin,
                })
            }
            RelationKind::ExchangeWrite(write) => {
                let mapped_input = require_mapped_relation(mapped, write.input, origin)?;
                let distribution = match write.distribution {
                    ExchangeDistribution::Single => ExchangeDistribution::Single,
                    ExchangeDistribution::RoundRobin { partitions } => {
                        ExchangeDistribution::RoundRobin { partitions }
                    }
                    ExchangeDistribution::Hash { keys, partitions } => {
                        let child_schema =
                            graph.require_relation_schema(mapped_input, origin)?.clone();
                        let keys = bind_key_expressions(graph, keys.as_slice(), &child_schema)?;
                        ExchangeDistribution::Hash { keys, partitions }
                    }
                };
                graph.add_relation_detached(Relation {
                    kind: RelationKind::ExchangeWrite(ExchangeWrite {
                        input: mapped_input,
                        distribution,
                        mode: write.mode,
                        placement: write.placement,
                    }),
                    schema: relation.schema,
                    origin,
                })
            }
            RelationKind::ExchangeRead(read) => {
                let producer = require_mapped_relation(mapped, read.producer, origin)?;
                graph.add_relation_detached(Relation {
                    kind: RelationKind::ExchangeRead(ExchangeRead {
                        producer,
                        mode: read.mode,
                    }),
                    schema: relation.schema,
                    origin,
                })
            }
            _ => remap_relation_children(graph, id, relation, mapped),
        }
    }
}

fn reachable_commands_with_expressions(graph: &PlanGraph) -> Vec<CommandId> {
    let reachable = graph.reachable_commands();
    let mut out = Vec::new();
    let mut i = 0usize;
    while i < graph.commands().len() {
        if i < reachable.len() && reachable[i] {
            let cmd = &graph.commands()[i];
            if !cmd.is_skipped_if_exists_check_constraint() {
                let mut exprs = Vec::new();
                cmd.push_scoped_expressions(&mut exprs);
                if !exprs.is_empty() {
                    out.push(CommandId(i as u32));
                }
            }
        }
        i += 1;
    }
    out
}

fn bind_commands_columns(graph: &mut PlanGraph, cmd_ids: &[CommandId]) -> PlanResult<()> {
    let mut i = 0usize;
    while i < cmd_ids.len() {
        bind_command_columns(graph, cmd_ids[i])?;
        i += 1;
    }
    Ok(())
}

fn bind_command_columns(graph: &mut PlanGraph, cmd_id: CommandId) -> PlanResult<()> {
    let Some(command) = graph.command(cmd_id).cloned() else {
        return Err(PlanError::InvalidIndex {
            origin: Origin::none(),
        });
    };
    let origin = command.origin;
    let mut items = Vec::new();
    command.push_scoped_expressions(&mut items);
    if items.is_empty() {
        return Ok(());
    }
    let bound_ids = bind_command_scoped_items(graph, &command, items.as_slice(), origin)?;
    if let Some(slot) = graph.command_mut(cmd_id) {
        slot.apply_scoped_expressions(bound_ids.as_slice());
    }
    Ok(())
}

fn bind_command_scoped_items(
    graph: &mut PlanGraph,
    command: &Command,
    items: &[ScopedExpression],
    origin: Origin,
) -> PlanResult<Vec<ExpressionId>> {
    let mut bound_ids = Vec::with_capacity(items.len());
    let mut idx = 0usize;
    while idx < items.len() {
        let active_schema = resolve_scope_schema(graph, command, &items[idx].scope, origin)?;
        let bound = bind_expression_to_relation(graph, items[idx].expression, &active_schema)?;
        bound_ids.push(bound);
        idx += 1;
    }
    Ok(bound_ids)
}

fn resolve_scope_schema(
    graph: &PlanGraph,
    command: &Command,
    scope: &ExpressionScope,
    origin: Origin,
) -> PlanResult<RelationSchema> {
    if scope.inputs.is_empty() {
        return Ok(RelationSchema::new(Vec::new()));
    }
    let mut combined = resolve_scope_input_schema(graph, command, scope.inputs[0], origin)?;
    let mut i = 1usize;
    while i < scope.inputs.len() {
        let next = resolve_scope_input_schema(graph, command, scope.inputs[i], origin)?;
        combined = combine_relation_schemas(&combined, &next);
        i += 1;
    }
    Ok(combined)
}

fn resolve_scope_input_schema(
    graph: &PlanGraph,
    command: &Command,
    input: ScopeInput,
    origin: Origin,
) -> PlanResult<RelationSchema> {
    match input {
        ScopeInput::Relation(relation_id) => {
            Ok(graph.require_relation_schema(relation_id, origin)?.clone())
        }
        ScopeInput::Schema { index, .. } => {
            if let Some(binding) = command.schema_bindings.get(index as usize) {
                Ok(binding.schema.clone())
            } else {
                Err(PlanError::InvalidIndex { origin })
            }
        }
    }
}

fn combine_relation_schemas(target: &RelationSchema, source: &RelationSchema) -> RelationSchema {
    let mut attributes = Vec::with_capacity(target.attributes.len() + source.attributes.len());
    for attr in &target.attributes {
        attributes.push(attr.clone());
    }
    for attr in &source.attributes {
        attributes.push(attr.clone());
    }
    RelationSchema::new(attributes)
}
