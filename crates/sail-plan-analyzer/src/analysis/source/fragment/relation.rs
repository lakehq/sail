// SPDX-License-Identifier: Apache-2.0

use alloc::vec::Vec;

use sail_plan_core::error::{PlanError, PlanResult};
use sail_plan_core::graph::{
    Aggregate, DataTypeId, Deferred, Distinct, ExpressionId, Filter, Generate, Hint, Join,
    JoinCondition, JoinCriteriaSyntax, JoinKeyPair, LateralJoin, Limit, LocalRelation, MonotonicId,
    NamedWindows, Origin, PivotSyntax, PivotValueSyntax, PlanGraph, PlanIdScope, Project,
    PushedFilter, Relation, RelationExtension, RelationId, RelationKind, Repartition,
    RepartitionKind, Sample, SampleFraction, Scan, ScanRead, SchemaPivot, SeededRandom, SelectItem,
    SetOperation, SnapshotId, SnapshotSelector, Sort, SourceId, SourceSyntax, SparkPartitionId,
    SubqueryAlias, SurfaceRelationOp, SymbolId, TableSampleMethod, Tail, UnpivotSyntax,
    UnpivotValueSyntax, ValueId, ValueReplacement, Values, WildcardOptions, WildcardReplaceColumn,
    WindowItem, WindowRelation, WindowSpec, WithCtes, WithParameters, WithRelations,
};
use sail_plan_core::rewrite::require_mapped_relation;

use crate::analysis::source::fragment::{
    FragmentImportContext, remap_call_args_full, remap_expr_list, remap_opt_expr,
    remap_relation_ids, remap_sort_orders_full, remap_window_spec_full, remap_with_relation_ids,
    require_mapped_expr,
};
use crate::analysis::source::helpers::{
    remap_metadata, remap_opt_symbol, remap_opt_symbol_list, remap_opt_symbol_pairs,
    remap_optional_symbol_vec, remap_schema, remap_source_options, remap_symbol_list,
    remap_symbol_pairs, remap_typed_value, require_mapped_symbol,
};

pub(crate) fn import_relation(
    graph: &mut PlanGraph,
    relation: &Relation,
    ctx: FragmentImportContext<'_>,
    relation_map: &[Option<RelationId>],
    expr_map: &[Option<ExpressionId>],
) -> PlanResult<Relation> {
    let origin = if relation.origin.id.is_some() {
        relation.origin
    } else {
        ctx.origin
    };
    let symbol_map = ctx.symbol_map;
    match &relation.kind {
        RelationKind::Scan(scan) => Ok(Relation::new(
            RelationKind::Scan(import_scan_relation(graph, scan, ctx, expr_map, origin)?),
            origin,
        )),
        RelationKind::Project(project) => Ok(Relation::new(
            RelationKind::Project(Project {
                input: require_mapped_relation(relation_map, project.input, origin)?,
                items: remap_select_items_full(
                    project.items.as_slice(),
                    symbol_map,
                    expr_map,
                    origin,
                )?,
            }),
            origin,
        )),
        RelationKind::Filter(filter) => Ok(Relation::new(
            RelationKind::Filter(Filter {
                input: require_mapped_relation(relation_map, filter.input, origin)?,
                predicate: require_mapped_expr(expr_map, filter.predicate, origin)?,
            }),
            origin,
        )),
        RelationKind::Join(join) => Ok(Relation::new(
            RelationKind::Join(Join {
                left: require_mapped_relation(relation_map, join.left, origin)?,
                right: require_mapped_relation(relation_map, join.right, origin)?,
                kind: join.kind,
                condition: remap_join_condition_deferred(
                    &join.condition,
                    symbol_map,
                    expr_map,
                    origin,
                )?,
                join_data_type: join.join_data_type,
                strategy: join.strategy,
            }),
            origin,
        )),
        RelationKind::Aggregate(agg) => Ok(Relation::new(
            RelationKind::Aggregate(Aggregate {
                input: require_mapped_relation(relation_map, agg.input, origin)?,
                grouping: remap_expr_list(agg.grouping.as_slice(), expr_map, origin)?,
                aggregates: remap_expr_list(agg.aggregates.as_slice(), expr_map, origin)?,
                aggregate_aliases: remap_opt_symbol_list(
                    agg.aggregate_aliases.as_slice(),
                    symbol_map,
                )?,
                having: remap_opt_expr(agg.having, expr_map, origin)?,
                with_grouping_expressions: agg.with_grouping_expressions,
                mode: agg.mode,
                slot_mapping: None,
            }),
            origin,
        )),
        RelationKind::Window(window) => Ok(Relation::new(
            RelationKind::Window(WindowRelation {
                input: require_mapped_relation(relation_map, window.input, origin)?,
                items: remap_window_items_full(
                    window.items.as_slice(),
                    symbol_map,
                    expr_map,
                    origin,
                )?,
            }),
            origin,
        )),
        RelationKind::Sort(sort) => Ok(Relation::new(
            RelationKind::Sort(Sort {
                input: require_mapped_relation(relation_map, sort.input, origin)?,
                order: remap_sort_orders_full(sort.order.as_slice(), expr_map, origin)?,
                is_global: sort.is_global,
                fetch: sort.fetch,
            }),
            origin,
        )),
        RelationKind::Limit(limit) => Ok(Relation::new(
            RelationKind::Limit(Limit {
                input: require_mapped_relation(relation_map, limit.input, origin)?,
                skip: remap_opt_expr(limit.skip, expr_map, origin)?,
                fetch: remap_opt_expr(limit.fetch, expr_map, origin)?,
                resolved_skip: limit.resolved_skip,
                resolved_fetch: limit.resolved_fetch,
            }),
            origin,
        )),
        RelationKind::Distinct(distinct) => {
            let on_expressions = match &distinct.on_expressions {
                Some(exprs) => Some(remap_expr_list(exprs.as_slice(), expr_map, origin)?),
                None => None,
            };
            Ok(Relation::new(
                RelationKind::Distinct(Distinct {
                    input: require_mapped_relation(relation_map, distinct.input, origin)?,
                    on_expressions,
                }),
                origin,
            ))
        }
        RelationKind::SetOperation(op) => Ok(Relation::new(
            RelationKind::SetOperation(SetOperation {
                left: require_mapped_relation(relation_map, op.left, origin)?,
                right: require_mapped_relation(relation_map, op.right, origin)?,
                kind: op.kind,
                is_all: op.is_all,
                by_name: op.by_name,
                allow_missing_columns: op.allow_missing_columns,
            }),
            origin,
        )),
        RelationKind::Values(values) => Ok(Relation::new(
            RelationKind::Values(Values {
                rows: remap_value_rows_full(values.rows.as_slice(), expr_map, origin)?,
            }),
            origin,
        )),
        RelationKind::Range(range) => Ok(Relation::new(RelationKind::Range(*range), origin)),
        RelationKind::LocalRelation(local) => {
            let site = graph.allocate_site_id()?;
            Ok(Relation::new(
                RelationKind::LocalRelation(LocalRelation {
                    site,
                    binding_id: require_mapped_symbol(local.binding_id, symbol_map)?,
                }),
                origin,
            ))
        }
        RelationKind::Empty(empty) => Ok(Relation::new(RelationKind::Empty(*empty), origin)),
        RelationKind::Generate(generate) => {
            let qualifier = match generate.qualifier {
                Some(sym) => Some(require_mapped_symbol(sym, symbol_map)?),
                None => None,
            };
            Ok(Relation::new(
                RelationKind::Generate(Generate {
                    input: require_mapped_relation(relation_map, generate.input, origin)?,
                    generator: require_mapped_expr(expr_map, generate.generator, origin)?,
                    outer: generate.outer,
                    qualifier,
                    column_names: remap_symbol_list(generate.column_names.as_slice(), symbol_map)?,
                }),
                origin,
            ))
        }
        RelationKind::LateralJoin(join) => Ok(Relation::new(
            RelationKind::LateralJoin(LateralJoin {
                left: require_mapped_relation(relation_map, join.left, origin)?,
                right: require_mapped_relation(relation_map, join.right, origin)?,
                kind: join.kind,
                condition: remap_opt_expr(join.condition, expr_map, origin)?,
            }),
            origin,
        )),
        RelationKind::Repartition(rep) => Ok(Relation::new(
            RelationKind::Repartition(Repartition {
                input: require_mapped_relation(relation_map, rep.input, origin)?,
                kind: remap_repartition_kind(&rep.kind, expr_map, origin)?,
                num_partitions: rep.num_partitions,
            }),
            origin,
        )),
        RelationKind::Sample(sample) => Ok(Relation::new(
            RelationKind::Sample(Sample {
                input: require_mapped_relation(relation_map, sample.input, origin)?,
                lower_bound_bits: sample.lower_bound_bits,
                upper_bound_bits: sample.upper_bound_bits,
                with_replacement: sample.with_replacement,
                seed: sample.seed,
                deterministic_order: sample.deterministic_order,
            }),
            origin,
        )),
        RelationKind::Tail(tail) => Ok(Relation::new(
            RelationKind::Tail(Tail {
                input: require_mapped_relation(relation_map, tail.input, origin)?,
                limit: require_mapped_expr(expr_map, tail.limit, origin)?,
                resolved_limit: tail.resolved_limit,
            }),
            origin,
        )),
        RelationKind::MonotonicId(node) => Ok(Relation::new(
            RelationKind::MonotonicId(MonotonicId {
                input: require_mapped_relation(relation_map, node.input, origin)?,
                column_name: require_mapped_symbol(node.column_name, symbol_map)?,
            }),
            origin,
        )),
        RelationKind::SparkPartitionId(node) => Ok(Relation::new(
            RelationKind::SparkPartitionId(SparkPartitionId {
                input: require_mapped_relation(relation_map, node.input, origin)?,
                column_name: require_mapped_symbol(node.column_name, symbol_map)?,
            }),
            origin,
        )),
        RelationKind::SeededRandom(node) => Ok(Relation::new(
            RelationKind::SeededRandom(SeededRandom {
                input: require_mapped_relation(relation_map, node.input, origin)?,
                column_name: require_mapped_symbol(node.column_name, symbol_map)?,
                seed: node.seed,
            }),
            origin,
        )),
        RelationKind::SchemaPivot(node) => Ok(Relation::new(
            RelationKind::SchemaPivot(SchemaPivot {
                input: require_mapped_relation(relation_map, node.input, origin)?,
                names: remap_symbol_list(node.names.as_slice(), symbol_map)?,
                values: remap_symbol_list(node.values.as_slice(), symbol_map)?,
            }),
            origin,
        )),
        RelationKind::Extension(ext) => {
            let site = graph.allocate_site_id()?;
            Ok(Relation::new(
                RelationKind::Extension(RelationExtension {
                    site,
                    kind: require_mapped_symbol(ext.kind, symbol_map)?,
                    payload_id: ext.payload_id,
                    inputs: remap_relation_ids(ext.inputs.as_slice(), relation_map, origin)?,
                    effect: ext.effect,
                }),
                origin,
            ))
        }
        RelationKind::SubqueryAlias(alias) => Ok(Relation::new(
            RelationKind::SubqueryAlias(SubqueryAlias {
                input: require_mapped_relation(relation_map, alias.input, origin)?,
                alias: require_mapped_symbol(alias.alias, symbol_map)?,
                qualifier: remap_symbol_list(alias.qualifier.as_slice(), symbol_map)?,
                columns: remap_symbol_list(alias.columns.as_slice(), symbol_map)?,
            }),
            origin,
        )),
        RelationKind::WithCtes(with_ctes) => Ok(Relation::new(
            RelationKind::WithCtes(WithCtes {
                input: require_mapped_relation(relation_map, with_ctes.input, origin)?,
                recursive: with_ctes.recursive,
                ctes: remap_ctes_full(with_ctes.ctes.as_slice(), symbol_map, relation_map, origin)?,
            }),
            origin,
        )),
        RelationKind::WithRelations(with_relations) => Ok(Relation::new(
            RelationKind::WithRelations(WithRelations {
                root: require_mapped_relation(relation_map, with_relations.root, origin)?,
                references: remap_with_relation_ids(
                    with_relations.references.as_slice(),
                    relation_map,
                    origin,
                )?,
            }),
            origin,
        )),
        RelationKind::WithParameters(params) => Ok(Relation::new(
            RelationKind::WithParameters(WithParameters {
                input: require_mapped_relation(relation_map, params.input, origin)?,
                positional: remap_expr_list(params.positional.as_slice(), expr_map, origin)?,
                named: remap_named_params_full(
                    params.named.as_slice(),
                    symbol_map,
                    expr_map,
                    origin,
                )?,
            }),
            origin,
        )),
        RelationKind::NamedWindows(windows) => Ok(Relation::new(
            RelationKind::NamedWindows(NamedWindows {
                input: require_mapped_relation(relation_map, windows.input, origin)?,
                windows: remap_named_windows_full(
                    windows.windows.as_slice(),
                    symbol_map,
                    expr_map,
                    origin,
                )?,
            }),
            origin,
        )),
        RelationKind::PlanIdScope(scope) => Ok(Relation::new(
            RelationKind::PlanIdScope(PlanIdScope {
                input: require_mapped_relation(relation_map, scope.input, origin)?,
                plan_id: scope.plan_id,
            }),
            origin,
        )),
        RelationKind::Hint(hint) => Ok(Relation::new(
            RelationKind::Hint(Hint {
                input: require_mapped_relation(relation_map, hint.input, origin)?,
                name: require_mapped_symbol(hint.name, symbol_map)?,
                parameters: remap_expr_list(hint.parameters.as_slice(), expr_map, origin)?,
            }),
            origin,
        )),
        RelationKind::SurfaceOp(op) => Ok(Relation::new(
            RelationKind::SurfaceOp(import_surface_op(
                graph,
                op,
                ctx,
                relation_map,
                expr_map,
                origin,
            )?),
            origin,
        )),
        RelationKind::ExchangeWrite(_)
        | RelationKind::ExchangeRead(_)
        | RelationKind::FragmentInput(_) => Err(PlanError::InvalidResponse { origin }),
    }
}

fn import_scan_relation(
    graph: &mut PlanGraph,
    scan: &Scan,
    ctx: FragmentImportContext<'_>,
    expr_map: &[Option<ExpressionId>],
    origin: Origin,
) -> PlanResult<Scan> {
    let site = graph.allocate_site_id()?;
    let source = match &scan.source {
        Deferred::Ready(id) => Deferred::Ready(require_mapped_source(ctx.source_map, *id, origin)?),
        Deferred::Pending(syntax) => Deferred::Pending(remap_source_syntax(
            syntax,
            ctx.symbol_map,
            ctx.type_map,
            expr_map,
            origin,
        )?),
    };
    let snapshot = match &scan.snapshot {
        Deferred::Ready(None) => Deferred::Ready(None),
        Deferred::Ready(Some(id)) => Deferred::Ready(Some(require_mapped_snapshot(
            ctx.snapshot_map,
            *id,
            origin,
        )?)),
        Deferred::Pending(selector) => Deferred::Pending(remap_snapshot_selector(
            selector,
            ctx.symbol_map,
            expr_map,
            origin,
        )?),
    };
    let read = match &scan.read {
        Deferred::Pending(_) => Deferred::pending(),
        Deferred::Ready(read) => Deferred::Ready(ScanRead {
            projection: read.projection.clone(),
            pushed_filters: remap_pushed_filters_full(
                read.pushed_filters.as_slice(),
                expr_map,
                origin,
            )?,
            partition_count: read.partition_count,
        }),
    };
    Ok(Scan {
        site,
        source,
        snapshot,
        read,
    })
}

fn import_surface_op(
    graph: &mut PlanGraph,
    op: &SurfaceRelationOp,
    ctx: FragmentImportContext<'_>,
    relation_map: &[Option<RelationId>],
    expr_map: &[Option<ExpressionId>],
    origin: Origin,
) -> PlanResult<SurfaceRelationOp> {
    let symbol_map = ctx.symbol_map;
    let type_map = ctx.type_map;
    let value_map = ctx.value_map;
    match op {
        SurfaceRelationOp::ToDf {
            input,
            column_names,
        } => Ok(SurfaceRelationOp::ToDf {
            input: require_mapped_relation(relation_map, *input, origin)?,
            column_names: remap_symbol_list(column_names.as_slice(), symbol_map)?,
        }),
        SurfaceRelationOp::WithColumnsRenamed { input, renames } => {
            Ok(SurfaceRelationOp::WithColumnsRenamed {
                input: require_mapped_relation(relation_map, *input, origin)?,
                renames: remap_symbol_pairs(renames.as_slice(), symbol_map)?,
            })
        }
        SurfaceRelationOp::Drop {
            input,
            columns,
            column_names,
        } => Ok(SurfaceRelationOp::Drop {
            input: require_mapped_relation(relation_map, *input, origin)?,
            columns: remap_expr_list(columns.as_slice(), expr_map, origin)?,
            column_names: remap_symbol_list(column_names.as_slice(), symbol_map)?,
        }),
        SurfaceRelationOp::WithColumns { input, aliases } => Ok(SurfaceRelationOp::WithColumns {
            input: require_mapped_relation(relation_map, *input, origin)?,
            aliases: remap_expr_list(aliases.as_slice(), expr_map, origin)?,
        }),
        SurfaceRelationOp::ToSchema {
            input,
            target_schema,
        } => Ok(SurfaceRelationOp::ToSchema {
            input: require_mapped_relation(relation_map, *input, origin)?,
            target_schema: remap_schema(target_schema, symbol_map, type_map)?,
        }),
        SurfaceRelationOp::FillNa {
            input,
            columns,
            values,
        } => Ok(SurfaceRelationOp::FillNa {
            input: require_mapped_relation(relation_map, *input, origin)?,
            columns: remap_symbol_list(columns.as_slice(), symbol_map)?,
            values: remap_expr_list(values.as_slice(), expr_map, origin)?,
        }),
        SurfaceRelationOp::DropNa {
            input,
            columns,
            min_non_nulls,
        } => Ok(SurfaceRelationOp::DropNa {
            input: require_mapped_relation(relation_map, *input, origin)?,
            columns: remap_symbol_list(columns.as_slice(), symbol_map)?,
            min_non_nulls: *min_non_nulls,
        }),
        SurfaceRelationOp::Replace {
            input,
            columns,
            replacements,
        } => Ok(SurfaceRelationOp::Replace {
            input: require_mapped_relation(relation_map, *input, origin)?,
            columns: remap_symbol_list(columns.as_slice(), symbol_map)?,
            replacements: remap_replacements_full(replacements.as_slice(), type_map, value_map)?,
        }),
        SurfaceRelationOp::Pivot(pivot) => {
            let grouping = match &pivot.grouping {
                Some(g) => Some(remap_expr_list(g.as_slice(), expr_map, origin)?),
                None => None,
            };
            let site = graph.allocate_site_id()?;
            Ok(SurfaceRelationOp::Pivot(PivotSyntax {
                site,
                input: require_mapped_relation(relation_map, pivot.input, origin)?,
                grouping,
                aggregate: remap_expr_list(pivot.aggregate.as_slice(), expr_map, origin)?,
                columns: remap_expr_list(pivot.columns.as_slice(), expr_map, origin)?,
                values: remap_pivot_values_full(
                    pivot.values.as_slice(),
                    symbol_map,
                    expr_map,
                    origin,
                )?,
                resolved: Deferred::pending(),
            }))
        }
        SurfaceRelationOp::Unpivot(unpivot) => {
            let ids = match &unpivot.ids {
                Some(ids) => Some(remap_expr_list(ids.as_slice(), expr_map, origin)?),
                None => None,
            };
            let values = match &unpivot.values {
                Some(v) => Some(remap_unpivot_values_full(
                    v.as_slice(),
                    symbol_map,
                    expr_map,
                    origin,
                )?),
                None => None,
            };
            Ok(SurfaceRelationOp::Unpivot(UnpivotSyntax {
                input: require_mapped_relation(relation_map, unpivot.input, origin)?,
                ids,
                values,
                variable_column_name: require_mapped_symbol(
                    unpivot.variable_column_name,
                    symbol_map,
                )?,
                value_column_names: remap_symbol_list(
                    unpivot.value_column_names.as_slice(),
                    symbol_map,
                )?,
                include_nulls: unpivot.include_nulls,
            }))
        }
        SurfaceRelationOp::TableSample {
            input,
            method,
            seed,
        } => {
            let method = match method {
                TableSampleMethod::Percent(e) => {
                    TableSampleMethod::Percent(require_mapped_expr(expr_map, *e, origin)?)
                }
                TableSampleMethod::Rows(e) => {
                    TableSampleMethod::Rows(require_mapped_expr(expr_map, *e, origin)?)
                }
                TableSampleMethod::Bucket {
                    numerator,
                    denominator,
                } => TableSampleMethod::Bucket {
                    numerator: *numerator,
                    denominator: *denominator,
                },
            };
            Ok(SurfaceRelationOp::TableSample {
                input: require_mapped_relation(relation_map, *input, origin)?,
                method,
                seed: *seed,
            })
        }
        SurfaceRelationOp::StatSummary { input, statistics } => {
            Ok(SurfaceRelationOp::StatSummary {
                input: require_mapped_relation(relation_map, *input, origin)?,
                statistics: remap_symbol_list(statistics.as_slice(), symbol_map)?,
            })
        }
        SurfaceRelationOp::StatDescribe { input, columns } => Ok(SurfaceRelationOp::StatDescribe {
            input: require_mapped_relation(relation_map, *input, origin)?,
            columns: remap_symbol_list(columns.as_slice(), symbol_map)?,
        }),
        SurfaceRelationOp::StatCrosstab {
            input,
            left_column,
            right_column,
        } => Ok(SurfaceRelationOp::StatCrosstab {
            input: require_mapped_relation(relation_map, *input, origin)?,
            left_column: require_mapped_symbol(*left_column, symbol_map)?,
            right_column: require_mapped_symbol(*right_column, symbol_map)?,
        }),
        SurfaceRelationOp::StatCov {
            input,
            left_column,
            right_column,
        } => Ok(SurfaceRelationOp::StatCov {
            input: require_mapped_relation(relation_map, *input, origin)?,
            left_column: require_mapped_symbol(*left_column, symbol_map)?,
            right_column: require_mapped_symbol(*right_column, symbol_map)?,
        }),
        SurfaceRelationOp::StatCorr {
            input,
            left_column,
            right_column,
            method,
        } => Ok(SurfaceRelationOp::StatCorr {
            input: require_mapped_relation(relation_map, *input, origin)?,
            left_column: require_mapped_symbol(*left_column, symbol_map)?,
            right_column: require_mapped_symbol(*right_column, symbol_map)?,
            method: require_mapped_symbol(*method, symbol_map)?,
        }),
        SurfaceRelationOp::StatSampleBy {
            input,
            column,
            fractions,
            seed,
        } => Ok(SurfaceRelationOp::StatSampleBy {
            input: require_mapped_relation(relation_map, *input, origin)?,
            column: require_mapped_expr(expr_map, *column, origin)?,
            fractions: remap_sample_fractions_full(fractions.as_slice(), type_map, value_map)?,
            seed: *seed,
        }),
        SurfaceRelationOp::LateralView {
            input,
            function,
            arguments,
            table_alias,
            column_aliases,
            outer,
        } => {
            let input = match input {
                Some(id) => Some(require_mapped_relation(relation_map, *id, origin)?),
                None => None,
            };
            let column_aliases = match column_aliases {
                Some(cols) => Some(remap_symbol_list(cols.as_slice(), symbol_map)?),
                None => None,
            };
            Ok(SurfaceRelationOp::LateralView {
                input,
                function: remap_symbol_list(function.as_slice(), symbol_map)?,
                arguments: remap_call_args_full(
                    arguments.as_slice(),
                    symbol_map,
                    expr_map,
                    origin,
                )?,
                table_alias: remap_symbol_list(table_alias.as_slice(), symbol_map)?,
                column_aliases,
                outer: *outer,
            })
        }
        SurfaceRelationOp::Deduplicate {
            input,
            column_names,
            all_columns_as_keys,
            within_watermark,
        } => Ok(SurfaceRelationOp::Deduplicate {
            input: require_mapped_relation(relation_map, *input, origin)?,
            column_names: remap_symbol_list(column_names.as_slice(), symbol_map)?,
            all_columns_as_keys: *all_columns_as_keys,
            within_watermark: *within_watermark,
        }),
    }
}

fn require_mapped_source(
    source_map: &[SourceId],
    id: SourceId,
    origin: Origin,
) -> PlanResult<SourceId> {
    let idx = id.0 as usize;
    if idx >= source_map.len() {
        return Err(PlanError::InvalidResponse { origin });
    }
    Ok(source_map[idx])
}

fn require_mapped_snapshot(
    snapshot_map: &[SnapshotId],
    id: SnapshotId,
    origin: Origin,
) -> PlanResult<SnapshotId> {
    let idx = id.0 as usize;
    if idx >= snapshot_map.len() {
        return Err(PlanError::InvalidResponse { origin });
    }
    Ok(snapshot_map[idx])
}

fn remap_source_syntax(
    syntax: &SourceSyntax,
    symbol_map: &[SymbolId],
    type_map: &[DataTypeId],
    expr_map: &[Option<ExpressionId>],
    origin: Origin,
) -> PlanResult<SourceSyntax> {
    match syntax {
        SourceSyntax::NamedTable { name, options } => Ok(SourceSyntax::NamedTable {
            name: remap_symbol_list(name.as_slice(), symbol_map)?,
            options: remap_source_options(options.as_slice(), symbol_map)?,
        }),
        SourceSyntax::DataSource {
            format,
            schema,
            paths,
            options,
            predicates,
            is_streaming,
        } => {
            let format = match format {
                Some(s) => Some(require_mapped_symbol(*s, symbol_map)?),
                None => None,
            };
            let schema = match schema {
                Some(s) => Some(remap_schema(s, symbol_map, type_map)?),
                None => None,
            };
            Ok(SourceSyntax::DataSource {
                format,
                schema,
                paths: remap_symbol_list(paths.as_slice(), symbol_map)?,
                options: remap_source_options(options.as_slice(), symbol_map)?,
                predicates: remap_expr_list(predicates.as_slice(), expr_map, origin)?,
                is_streaming: *is_streaming,
            })
        }
        SourceSyntax::TableFunction {
            name,
            arguments,
            options,
        } => Ok(SourceSyntax::TableFunction {
            name: remap_symbol_list(name.as_slice(), symbol_map)?,
            arguments: remap_call_args_full(arguments.as_slice(), symbol_map, expr_map, origin)?,
            options: remap_source_options(options.as_slice(), symbol_map)?,
        }),
        SourceSyntax::DynamicTable {
            name_expression,
            options,
        } => Ok(SourceSyntax::DynamicTable {
            name_expression: require_mapped_expr(expr_map, *name_expression, origin)?,
            options: remap_source_options(options.as_slice(), symbol_map)?,
        }),
    }
}

fn remap_snapshot_selector(
    selector: &SnapshotSelector,
    symbol_map: &[SymbolId],
    expr_map: &[Option<ExpressionId>],
    origin: Origin,
) -> PlanResult<SnapshotSelector> {
    match selector {
        SnapshotSelector::Latest => Ok(SnapshotSelector::Latest),
        SnapshotSelector::Version(v) => Ok(SnapshotSelector::Version(*v)),
        SnapshotSelector::VersionExpression(e) => Ok(SnapshotSelector::VersionExpression(
            require_mapped_expr(expr_map, *e, origin)?,
        )),
        SnapshotSelector::TimestampMicroseconds(ts) => {
            Ok(SnapshotSelector::TimestampMicroseconds(*ts))
        }
        SnapshotSelector::TimestampExpression(e) => Ok(SnapshotSelector::TimestampExpression(
            require_mapped_expr(expr_map, *e, origin)?,
        )),
        SnapshotSelector::BranchOrTag(s) => Ok(SnapshotSelector::BranchOrTag(
            require_mapped_symbol(*s, symbol_map)?,
        )),
    }
}

fn remap_select_items_full(
    items: &[SelectItem],
    symbol_map: &[SymbolId],
    expr_map: &[Option<ExpressionId>],
    origin: Origin,
) -> PlanResult<Vec<SelectItem>> {
    let mut out = Vec::with_capacity(items.len());
    for item in items {
        out.push(remap_select_item_full(item, symbol_map, expr_map, origin)?);
    }
    Ok(out)
}

fn remap_select_item_full(
    item: &SelectItem,
    symbol_map: &[SymbolId],
    expr_map: &[Option<ExpressionId>],
    origin: Origin,
) -> PlanResult<SelectItem> {
    match item {
        SelectItem::Expression {
            expression,
            alias,
            metadata,
        } => {
            let alias = match alias {
                Some(sym) => Some(require_mapped_symbol(*sym, symbol_map)?),
                None => None,
            };
            let metadata = match metadata {
                Some(m) => Some(remap_metadata(m, symbol_map)?),
                None => None,
            };
            Ok(SelectItem::Expression {
                expression: require_mapped_expr(expr_map, *expression, origin)?,
                alias,
                metadata,
            })
        }
        SelectItem::Wildcard {
            qualifier,
            plan_id,
            options,
        } => Ok(SelectItem::Wildcard {
            qualifier: remap_symbol_list(qualifier.as_slice(), symbol_map)?,
            plan_id: *plan_id,
            options: remap_wildcard_options_full(options, symbol_map, expr_map, origin)?,
        }),
        SelectItem::Regex { pattern, plan_id } => Ok(SelectItem::Regex {
            pattern: require_mapped_symbol(*pattern, symbol_map)?,
            plan_id: *plan_id,
        }),
    }
}

fn remap_wildcard_options_full(
    options: &WildcardOptions,
    symbol_map: &[SymbolId],
    expr_map: &[Option<ExpressionId>],
    origin: Origin,
) -> PlanResult<WildcardOptions> {
    let ilike_pattern = remap_opt_symbol(options.ilike_pattern, symbol_map)?;
    let exclude_columns = remap_optional_symbol_vec(&options.exclude_columns, symbol_map)?;
    let except_columns = remap_optional_symbol_vec(&options.except_columns, symbol_map)?;
    let replace_columns =
        remap_opt_wildcard_replaces_full(&options.replace_columns, symbol_map, expr_map, origin)?;
    let rename_columns = remap_opt_symbol_pairs(&options.rename_columns, symbol_map)?;
    Ok(WildcardOptions {
        ilike_pattern,
        exclude_columns,
        except_columns,
        replace_columns,
        rename_columns,
    })
}

fn remap_opt_wildcard_replaces_full(
    replaces: &Option<Vec<WildcardReplaceColumn>>,
    symbol_map: &[SymbolId],
    expr_map: &[Option<ExpressionId>],
    origin: Origin,
) -> PlanResult<Option<Vec<WildcardReplaceColumn>>> {
    match replaces {
        Some(replaces) => Ok(Some(remap_wildcard_replaces_full(
            replaces.as_slice(),
            symbol_map,
            expr_map,
            origin,
        )?)),
        None => Ok(None),
    }
}

fn remap_wildcard_replaces_full(
    replaces: &[WildcardReplaceColumn],
    symbol_map: &[SymbolId],
    expr_map: &[Option<ExpressionId>],
    origin: Origin,
) -> PlanResult<Vec<WildcardReplaceColumn>> {
    let mut out = Vec::with_capacity(replaces.len());
    for replace in replaces {
        out.push(WildcardReplaceColumn {
            expression: require_mapped_expr(expr_map, replace.expression, origin)?,
            column_name: require_mapped_symbol(replace.column_name, symbol_map)?,
            as_keyword: replace.as_keyword,
        });
    }
    Ok(out)
}

fn remap_join_condition_deferred(
    condition: &Deferred<JoinCondition, JoinCriteriaSyntax>,
    symbol_map: &[SymbolId],
    expr_map: &[Option<ExpressionId>],
    origin: Origin,
) -> PlanResult<Deferred<JoinCondition, JoinCriteriaSyntax>> {
    match condition {
        Deferred::Pending(JoinCriteriaSyntax::Natural) => {
            Ok(Deferred::Pending(JoinCriteriaSyntax::Natural))
        }
        Deferred::Pending(JoinCriteriaSyntax::None) => {
            Ok(Deferred::Pending(JoinCriteriaSyntax::None))
        }
        Deferred::Pending(JoinCriteriaSyntax::Using(names)) => Ok(Deferred::Pending(
            JoinCriteriaSyntax::Using(remap_symbol_list(names.as_slice(), symbol_map)?),
        )),
        Deferred::Pending(JoinCriteriaSyntax::On(e)) => Ok(Deferred::Pending(
            JoinCriteriaSyntax::On(require_mapped_expr(expr_map, *e, origin)?),
        )),
        Deferred::Ready(c) => Ok(Deferred::Ready(JoinCondition {
            equi_keys: remap_join_keys_full(c.equi_keys.as_slice(), expr_map, origin)?,
            filter: remap_opt_expr(c.filter, expr_map, origin)?,
            null_aware: c.null_aware,
        })),
    }
}

fn remap_join_keys_full(
    keys: &[JoinKeyPair],
    expr_map: &[Option<ExpressionId>],
    origin: Origin,
) -> PlanResult<Vec<JoinKeyPair>> {
    let mut out = Vec::with_capacity(keys.len());
    for pair in keys {
        out.push(JoinKeyPair {
            left: require_mapped_expr(expr_map, pair.left, origin)?,
            right: require_mapped_expr(expr_map, pair.right, origin)?,
            null_safe: pair.null_safe,
        });
    }
    Ok(out)
}

fn remap_window_items_full(
    items: &[WindowItem],
    symbol_map: &[SymbolId],
    expr_map: &[Option<ExpressionId>],
    origin: Origin,
) -> PlanResult<Vec<WindowItem>> {
    let mut out = Vec::with_capacity(items.len());
    for item in items {
        out.push(WindowItem {
            expression: require_mapped_expr(expr_map, item.expression, origin)?,
            alias: require_mapped_symbol(item.alias, symbol_map)?,
        });
    }
    Ok(out)
}

fn remap_value_rows_full(
    rows: &[Vec<ExpressionId>],
    expr_map: &[Option<ExpressionId>],
    origin: Origin,
) -> PlanResult<Vec<Vec<ExpressionId>>> {
    let mut out = Vec::with_capacity(rows.len());
    for row in rows {
        out.push(remap_expr_list(row.as_slice(), expr_map, origin)?);
    }
    Ok(out)
}

fn remap_pushed_filters_full(
    filters: &[PushedFilter],
    expr_map: &[Option<ExpressionId>],
    origin: Origin,
) -> PlanResult<Vec<PushedFilter>> {
    let mut out = Vec::with_capacity(filters.len());
    for f in filters {
        out.push(PushedFilter {
            expression: require_mapped_expr(expr_map, f.expression, origin)?,
            exact: f.exact,
        });
    }
    Ok(out)
}

fn remap_replacements_full(
    replacements: &[ValueReplacement],
    type_map: &[DataTypeId],
    value_map: &[ValueId],
) -> PlanResult<Vec<ValueReplacement>> {
    let mut out = Vec::with_capacity(replacements.len());
    for replacement in replacements {
        out.push(ValueReplacement {
            old_value: remap_typed_value(replacement.old_value, type_map, value_map)?,
            new_value: remap_typed_value(replacement.new_value, type_map, value_map)?,
        });
    }
    Ok(out)
}

fn remap_pivot_values_full(
    values: &[PivotValueSyntax],
    symbol_map: &[SymbolId],
    expr_map: &[Option<ExpressionId>],
    origin: Origin,
) -> PlanResult<Vec<PivotValueSyntax>> {
    let mut out = Vec::with_capacity(values.len());
    for value in values {
        let alias = match value.alias {
            Some(sym) => Some(require_mapped_symbol(sym, symbol_map)?),
            None => None,
        };
        out.push(PivotValueSyntax {
            values: remap_expr_list(value.values.as_slice(), expr_map, origin)?,
            alias,
        });
    }
    Ok(out)
}

fn remap_unpivot_values_full(
    values: &[UnpivotValueSyntax],
    symbol_map: &[SymbolId],
    expr_map: &[Option<ExpressionId>],
    origin: Origin,
) -> PlanResult<Vec<UnpivotValueSyntax>> {
    let mut out = Vec::with_capacity(values.len());
    for value in values {
        let alias = match value.alias {
            Some(sym) => Some(require_mapped_symbol(sym, symbol_map)?),
            None => None,
        };
        out.push(UnpivotValueSyntax {
            columns: remap_expr_list(value.columns.as_slice(), expr_map, origin)?,
            alias,
        });
    }
    Ok(out)
}

fn remap_sample_fractions_full(
    fractions: &[SampleFraction],
    type_map: &[DataTypeId],
    value_map: &[ValueId],
) -> PlanResult<Vec<SampleFraction>> {
    let mut out = Vec::with_capacity(fractions.len());
    for fraction in fractions {
        out.push(SampleFraction {
            stratum: remap_typed_value(fraction.stratum, type_map, value_map)?,
            fraction_bits: fraction.fraction_bits,
        });
    }
    Ok(out)
}

fn remap_ctes_full(
    ctes: &[(SymbolId, RelationId)],
    symbol_map: &[SymbolId],
    relation_map: &[Option<RelationId>],
    origin: Origin,
) -> PlanResult<Vec<(SymbolId, RelationId)>> {
    let mut out = Vec::with_capacity(ctes.len());
    for &(name, relation) in ctes {
        out.push((
            require_mapped_symbol(name, symbol_map)?,
            require_mapped_relation(relation_map, relation, origin)?,
        ));
    }
    Ok(out)
}

fn remap_named_params_full(
    named: &[(SymbolId, ExpressionId)],
    symbol_map: &[SymbolId],
    expr_map: &[Option<ExpressionId>],
    origin: Origin,
) -> PlanResult<Vec<(SymbolId, ExpressionId)>> {
    let mut out = Vec::with_capacity(named.len());
    for &(name, expr) in named {
        out.push((
            require_mapped_symbol(name, symbol_map)?,
            require_mapped_expr(expr_map, expr, origin)?,
        ));
    }
    Ok(out)
}

fn remap_named_windows_full(
    windows: &[(SymbolId, WindowSpec)],
    symbol_map: &[SymbolId],
    expr_map: &[Option<ExpressionId>],
    origin: Origin,
) -> PlanResult<Vec<(SymbolId, WindowSpec)>> {
    let mut out = Vec::with_capacity(windows.len());
    for (name, spec) in windows {
        out.push((
            require_mapped_symbol(*name, symbol_map)?,
            remap_window_spec_full(spec, symbol_map, expr_map, origin)?,
        ));
    }
    Ok(out)
}

fn remap_repartition_kind(
    kind: &RepartitionKind,
    expr_map: &[Option<ExpressionId>],
    origin: Origin,
) -> PlanResult<RepartitionKind> {
    match kind {
        RepartitionKind::RoundRobin => Ok(RepartitionKind::RoundRobin),
        RepartitionKind::Coalesce => Ok(RepartitionKind::Coalesce),
        RepartitionKind::Hash(exprs) => Ok(RepartitionKind::Hash(remap_expr_list(
            exprs.as_slice(),
            expr_map,
            origin,
        )?)),
    }
}
