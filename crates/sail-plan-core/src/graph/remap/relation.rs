// SPDX-License-Identifier: Apache-2.0

use alloc::vec::Vec;

use crate::error::PlanResult;
use crate::graph::PlanGraph;
use crate::graph::deferred::Deferred;
use crate::graph::expression::{SelectItem, WildcardOptions, WildcardReplaceColumn, WindowSpec};
use crate::graph::id::{DataTypeId, ExpressionId, RelationId, SnapshotId, SourceId, SymbolId};
use crate::graph::origin::Origin;
use crate::graph::relation::{
    Aggregate, AggregateSlotMapping, Buffer, ColumnStatistics, Cooperative, Distinct,
    ExchangeDistribution, ExchangeRead, ExchangeWrite, Filter, Generate, Hint, Join, JoinCondition,
    JoinCriteriaSyntax, JoinKeyPair, LateralJoin, Limit, LocalLimit, LocalRelation, MonotonicId,
    NamedWindows, OutputRequirement, PartitionedTopK, PivotSyntax, PivotValueSyntax, PlanIdScope,
    Project, PushedFilter, RelationExtension, RelationKind, Repartition, RepartitionKind,
    ResolvedPivotData, ResolvedPivotValue, Sample, SampleFraction, Scan, ScanRead, ScanStatistics,
    SchemaPivot, SeededRandom, SeededRandomColumn, SetOperation, SharedCteRef, SnapshotSelector,
    Sort, SourceSyntax, SparkPartitionId, SubqueryAlias, SurfaceRelationOp, TableSampleMethod,
    Tail, UnpivotSyntax, UnpivotValueSyntax, ValueReplacement, Values, WindowItem, WindowRelation,
    WithCtes, WithParameters, WithRelations,
};
use crate::graph::remap::GraphIdMaps;

/// Returns `true` when `kind` is a leaf relation with no child relation inputs.
pub fn is_leaf_relation_kind(kind: &RelationKind) -> bool {
    matches!(
        kind,
        RelationKind::Scan(_)
            | RelationKind::Values(_)
            | RelationKind::Range(_)
            | RelationKind::LocalRelation(_)
            | RelationKind::Empty(_)
            | RelationKind::FragmentInput(_)
    )
}

/// Returns `true` when `kind` is allowed in the analyzed logical optimization pipeline.
pub fn is_analyzed_logical_relation_kind(kind: &RelationKind) -> bool {
    !matches!(
        kind,
        RelationKind::SubqueryAlias(_)
            | RelationKind::WithCtes(_)
            | RelationKind::WithRelations(_)
            | RelationKind::WithParameters(_)
            | RelationKind::NamedWindows(_)
            | RelationKind::PlanIdScope(_)
            | RelationKind::Hint(_)
            | RelationKind::SurfaceOp(_)
    )
}

/// Allocates a fresh `SiteId` on `kind` when it carries a site identifier.
pub fn allocate_fresh_relation_site(
    graph: &mut PlanGraph,
    kind: &mut RelationKind,
) -> PlanResult<()> {
    match kind {
        RelationKind::Scan(scan) => {
            scan.site = graph.allocate_site_id()?;
        }
        RelationKind::LocalRelation(local) => {
            local.site = graph.allocate_site_id()?;
        }
        RelationKind::Extension(ext) => {
            ext.site = graph.allocate_site_id()?;
        }
        RelationKind::SurfaceOp(SurfaceRelationOp::Pivot(pivot)) => {
            pivot.site = graph.allocate_site_id()?;
        }
        RelationKind::SurfaceOp(
            SurfaceRelationOp::StatSummary { site, .. }
            | SurfaceRelationOp::StatDescribe { site, .. }
            | SurfaceRelationOp::StatCrosstab { site, .. },
        ) => {
            *site = graph.allocate_site_id()?;
        }
        _ => {}
    }
    Ok(())
}

/// Clears `Aggregate.slot_mapping` if `kind` is an `Aggregate`.
pub fn clear_aggregate_slot_mapping(kind: &mut RelationKind) {
    if let RelationKind::Aggregate(agg) = kind {
        agg.slot_mapping = None;
    }
}

/// Resets `PivotSyntax.resolved` to pending if `kind` is a `SurfaceOp(Pivot)`.
pub fn reset_pivot_resolved(kind: &mut RelationKind) {
    if let RelationKind::SurfaceOp(SurfaceRelationOp::Pivot(pivot)) = kind {
        pivot.resolved = Deferred::pending();
    }
}

/// Remaps every ID inside `kind` using `maps`, preserving site IDs and `Aggregate.slot_mapping`.
pub fn remap_relation_kind(
    kind: &RelationKind,
    maps: GraphIdMaps<'_>,
    origin: Origin,
) -> PlanResult<RelationKind> {
    match kind {
        RelationKind::Scan(scan) => Ok(RelationKind::Scan(remap_scan(scan, maps, origin)?)),
        RelationKind::Project(project) => Ok(RelationKind::Project(Project {
            input: maps.relation(project.input, origin)?,
            items: remap_select_items(project.items.as_slice(), maps, origin)?,
        })),
        RelationKind::Filter(filter) => Ok(RelationKind::Filter(Filter {
            input: maps.relation(filter.input, origin)?,
            predicate: maps.expression(filter.predicate, origin)?,
        })),
        RelationKind::Join(join) => Ok(RelationKind::Join(Join {
            left: maps.relation(join.left, origin)?,
            right: maps.relation(join.right, origin)?,
            kind: join.kind,
            condition: remap_join_condition(&join.condition, maps, origin)?,
            join_data_type: join.join_data_type,
            strategy: join.strategy.clone(),
        })),
        RelationKind::Aggregate(agg) => Ok(RelationKind::Aggregate(Aggregate {
            input: maps.relation(agg.input, origin)?,
            grouping: maps.expression_list(agg.grouping.as_slice(), origin)?,
            aggregates: maps.expression_list(agg.aggregates.as_slice(), origin)?,
            aggregate_aliases: maps.opt_symbol_list(agg.aggregate_aliases.as_slice(), origin)?,
            having: maps.opt_expression(agg.having, origin)?,
            with_grouping_expressions: agg.with_grouping_expressions,
            mode: agg.mode,
            limit: agg.limit,
            slot_mapping: remap_aggregate_slot_mapping(&agg.slot_mapping, maps, origin)?,
        })),
        RelationKind::Window(window) => Ok(RelationKind::Window(WindowRelation {
            input: maps.relation(window.input, origin)?,
            items: remap_window_items(window.items.as_slice(), maps, origin)?,
        })),
        RelationKind::PartitionedTopK(top_k) => {
            Ok(RelationKind::PartitionedTopK(PartitionedTopK {
                input: maps.relation(top_k.input, origin)?,
                function: top_k.function,
                partition_by: maps.expression_list(top_k.partition_by.as_slice(), origin)?,
                order_by: maps.sort_orders(top_k.order_by.as_slice(), origin)?,
                fetch: top_k.fetch,
                emit_rank_column: maps.opt_symbol(top_k.emit_rank_column, origin)?,
            }))
        }
        RelationKind::Sort(sort) => Ok(RelationKind::Sort(Sort {
            input: maps.relation(sort.input, origin)?,
            order: maps.sort_orders(sort.order.as_slice(), origin)?,
            is_global: sort.is_global,
            fetch: sort.fetch,
        })),
        RelationKind::Limit(limit) => Ok(RelationKind::Limit(Limit {
            input: maps.relation(limit.input, origin)?,
            skip: maps.opt_expression(limit.skip, origin)?,
            fetch: maps.opt_expression(limit.fetch, origin)?,
            resolved_skip: limit.resolved_skip,
            resolved_fetch: limit.resolved_fetch,
        })),
        RelationKind::LocalLimit(limit) => Ok(RelationKind::LocalLimit(LocalLimit {
            input: maps.relation(limit.input, origin)?,
            fetch: limit.fetch,
        })),
        RelationKind::Distinct(distinct) => Ok(RelationKind::Distinct(Distinct {
            input: maps.relation(distinct.input, origin)?,
            on_expressions: maps.opt_expression_list(&distinct.on_expressions, origin)?,
        })),
        RelationKind::SetOperation(op) => Ok(RelationKind::SetOperation(SetOperation {
            left: maps.relation(op.left, origin)?,
            right: maps.relation(op.right, origin)?,
            kind: op.kind,
            is_all: op.is_all,
            by_name: op.by_name,
            allow_missing_columns: op.allow_missing_columns,
        })),
        RelationKind::Values(values) => Ok(RelationKind::Values(Values {
            rows: maps.expression_lists(values.rows.as_slice(), origin)?,
        })),
        RelationKind::Range(range) => Ok(RelationKind::Range(*range)),
        RelationKind::LocalRelation(local) => Ok(RelationKind::LocalRelation(LocalRelation {
            site: local.site,
            binding_id: maps.symbol(local.binding_id, origin)?,
            byte_size: local.byte_size,
        })),
        RelationKind::Empty(empty) => Ok(RelationKind::Empty(*empty)),
        RelationKind::Generate(generate) => Ok(RelationKind::Generate(Generate {
            input: maps.relation(generate.input, origin)?,
            generator: maps.expression(generate.generator, origin)?,
            outer: generate.outer,
            qualifier: maps.opt_symbol(generate.qualifier, origin)?,
            column_names: maps.symbol_list(generate.column_names.as_slice(), origin)?,
        })),
        RelationKind::LateralJoin(join) => Ok(RelationKind::LateralJoin(LateralJoin {
            left: maps.relation(join.left, origin)?,
            right: maps.relation(join.right, origin)?,
            kind: join.kind,
            condition: maps.opt_expression(join.condition, origin)?,
        })),
        RelationKind::Repartition(rep) => Ok(RelationKind::Repartition(Repartition {
            input: maps.relation(rep.input, origin)?,
            kind: remap_repartition_kind(&rep.kind, maps, origin)?,
            num_partitions: rep.num_partitions,
        })),
        RelationKind::Buffer(buffer) => Ok(RelationKind::Buffer(Buffer {
            input: maps.relation(buffer.input, origin)?,
            capacity: buffer.capacity,
        })),
        RelationKind::Cooperative(coop) => Ok(RelationKind::Cooperative(Cooperative {
            input: maps.relation(coop.input, origin)?,
        })),
        RelationKind::OutputRequirement(req) => {
            Ok(RelationKind::OutputRequirement(OutputRequirement {
                input: maps.relation(req.input, origin)?,
                ordering: maps.sort_orders(req.ordering.as_slice(), origin)?,
                distribution: req.distribution,
                fetch: req.fetch,
            }))
        }
        RelationKind::Sample(sample) => Ok(RelationKind::Sample(Sample {
            input: maps.relation(sample.input, origin)?,
            lower_bound_bits: sample.lower_bound_bits,
            upper_bound_bits: sample.upper_bound_bits,
            with_replacement: sample.with_replacement,
            seed: sample.seed,
            deterministic_order: sample.deterministic_order,
        })),
        RelationKind::Tail(tail) => Ok(RelationKind::Tail(Tail {
            input: maps.relation(tail.input, origin)?,
            limit: maps.expression(tail.limit, origin)?,
            resolved_limit: tail.resolved_limit,
        })),
        RelationKind::MonotonicId(node) => Ok(RelationKind::MonotonicId(MonotonicId {
            input: maps.relation(node.input, origin)?,
            column_name: maps.symbol(node.column_name, origin)?,
        })),
        RelationKind::SparkPartitionId(node) => {
            Ok(RelationKind::SparkPartitionId(SparkPartitionId {
                input: maps.relation(node.input, origin)?,
                column_name: maps.symbol(node.column_name, origin)?,
            }))
        }
        RelationKind::SeededRandom(node) => Ok(RelationKind::SeededRandom(SeededRandom {
            input: maps.relation(node.input, origin)?,
            columns: remap_seeded_random_columns(node.columns.as_slice(), maps, origin)?,
        })),
        RelationKind::SchemaPivot(node) => Ok(RelationKind::SchemaPivot(SchemaPivot {
            input: maps.relation(node.input, origin)?,
            names: maps.symbol_list(node.names.as_slice(), origin)?,
            values: maps.symbol_list(node.values.as_slice(), origin)?,
        })),
        RelationKind::Extension(ext) => Ok(RelationKind::Extension(RelationExtension {
            site: ext.site,
            kind: maps.symbol(ext.kind, origin)?,
            payload_id: ext.payload_id,
            inputs: maps.relation_list(ext.inputs.as_slice(), origin)?,
            effect: ext.effect,
            volatile: ext.volatile,
        })),
        RelationKind::SharedCteRef(cte) => Ok(RelationKind::SharedCteRef(SharedCteRef {
            id: cte.id,
            name: maps.symbol(cte.name, origin)?,
            body: maps.relation(cte.body, origin)?,
            renewed: cte.renewed,
            nested: cte.nested,
            from_view: cte.from_view,
        })),
        RelationKind::ExchangeWrite(write) => Ok(RelationKind::ExchangeWrite(ExchangeWrite {
            input: maps.relation(write.input, origin)?,
            distribution: remap_exchange_distribution(&write.distribution, maps, origin)?,
            mode: write.mode,
            placement: write.placement,
        })),
        RelationKind::ExchangeRead(read) => Ok(RelationKind::ExchangeRead(ExchangeRead {
            producer: maps.relation(read.producer, origin)?,
            mode: read.mode,
        })),
        RelationKind::FragmentInput(input_id) => Ok(RelationKind::FragmentInput(*input_id)),
        RelationKind::SubqueryAlias(alias) => Ok(RelationKind::SubqueryAlias(SubqueryAlias {
            input: maps.relation(alias.input, origin)?,
            alias: maps.symbol(alias.alias, origin)?,
            qualifier: maps.symbol_list(alias.qualifier.as_slice(), origin)?,
            columns: maps.symbol_list(alias.columns.as_slice(), origin)?,
        })),
        RelationKind::WithCtes(with_ctes) => Ok(RelationKind::WithCtes(WithCtes {
            input: maps.relation(with_ctes.input, origin)?,
            recursive: with_ctes.recursive,
            ctes: remap_cte_entries(with_ctes.ctes.as_slice(), maps, origin)?,
            from_view: with_ctes.from_view,
        })),
        RelationKind::WithRelations(with_relations) => {
            Ok(RelationKind::WithRelations(WithRelations {
                root: maps.relation(with_relations.root, origin)?,
                references: remap_with_relation_entries(
                    with_relations.references.as_slice(),
                    maps,
                    origin,
                )?,
            }))
        }
        RelationKind::WithParameters(params) => Ok(RelationKind::WithParameters(WithParameters {
            input: maps.relation(params.input, origin)?,
            positional: maps.expression_list(params.positional.as_slice(), origin)?,
            named: remap_named_parameter_entries(params.named.as_slice(), maps, origin)?,
        })),
        RelationKind::NamedWindows(windows) => Ok(RelationKind::NamedWindows(NamedWindows {
            input: maps.relation(windows.input, origin)?,
            windows: remap_named_window_entries(windows.windows.as_slice(), maps, origin)?,
        })),
        RelationKind::PlanIdScope(scope) => Ok(RelationKind::PlanIdScope(PlanIdScope {
            input: maps.relation(scope.input, origin)?,
            plan_id: scope.plan_id,
        })),
        RelationKind::Hint(hint) => Ok(RelationKind::Hint(Hint {
            input: maps.relation(hint.input, origin)?,
            name: maps.symbol(hint.name, origin)?,
            parameters: maps.expression_list(hint.parameters.as_slice(), origin)?,
        })),
        RelationKind::SurfaceOp(op) => {
            Ok(RelationKind::SurfaceOp(remap_surface_op(op, maps, origin)?))
        }
    }
}

/// Remaps every ID inside a `SurfaceRelationOp` using `maps`, preserving `PivotSyntax.site`
/// and `PivotSyntax.resolved`.
pub fn remap_surface_op(
    op: &SurfaceRelationOp,
    maps: GraphIdMaps<'_>,
    origin: Origin,
) -> PlanResult<SurfaceRelationOp> {
    match op {
        SurfaceRelationOp::ToDf {
            input,
            column_names,
        } => Ok(SurfaceRelationOp::ToDf {
            input: maps.relation(*input, origin)?,
            column_names: maps.symbol_list(column_names.as_slice(), origin)?,
        }),
        SurfaceRelationOp::WithColumnsRenamed { input, renames } => {
            Ok(SurfaceRelationOp::WithColumnsRenamed {
                input: maps.relation(*input, origin)?,
                renames: maps.symbol_pairs(renames.as_slice(), origin)?,
            })
        }
        SurfaceRelationOp::Drop {
            input,
            columns,
            column_names,
        } => Ok(SurfaceRelationOp::Drop {
            input: maps.relation(*input, origin)?,
            columns: maps.expression_list(columns.as_slice(), origin)?,
            column_names: maps.symbol_list(column_names.as_slice(), origin)?,
        }),
        SurfaceRelationOp::WithColumns { input, aliases } => Ok(SurfaceRelationOp::WithColumns {
            input: maps.relation(*input, origin)?,
            aliases: maps.expression_list(aliases.as_slice(), origin)?,
        }),
        SurfaceRelationOp::ToSchema {
            input,
            target_schema,
        } => Ok(SurfaceRelationOp::ToSchema {
            input: maps.relation(*input, origin)?,
            target_schema: maps.schema(target_schema, origin)?,
        }),
        SurfaceRelationOp::FillNa {
            input,
            columns,
            values,
        } => Ok(SurfaceRelationOp::FillNa {
            input: maps.relation(*input, origin)?,
            columns: maps.symbol_list(columns.as_slice(), origin)?,
            values: maps.expression_list(values.as_slice(), origin)?,
        }),
        SurfaceRelationOp::DropNa {
            input,
            columns,
            min_non_nulls,
        } => Ok(SurfaceRelationOp::DropNa {
            input: maps.relation(*input, origin)?,
            columns: maps.symbol_list(columns.as_slice(), origin)?,
            min_non_nulls: *min_non_nulls,
        }),
        SurfaceRelationOp::Replace {
            input,
            columns,
            replacements,
        } => Ok(SurfaceRelationOp::Replace {
            input: maps.relation(*input, origin)?,
            columns: maps.symbol_list(columns.as_slice(), origin)?,
            replacements: remap_value_replacements(replacements.as_slice(), maps, origin)?,
        }),
        SurfaceRelationOp::Pivot(pivot) => Ok(SurfaceRelationOp::Pivot(PivotSyntax {
            site: pivot.site,
            input: maps.relation(pivot.input, origin)?,
            grouping: maps.opt_expression_list(&pivot.grouping, origin)?,
            aggregate: maps.expression_list(pivot.aggregate.as_slice(), origin)?,
            columns: maps.expression_list(pivot.columns.as_slice(), origin)?,
            values: remap_pivot_values(pivot.values.as_slice(), maps, origin)?,
            resolved: remap_resolved_pivot(&pivot.resolved, maps, origin)?,
        })),
        SurfaceRelationOp::Unpivot(unpivot) => Ok(SurfaceRelationOp::Unpivot(UnpivotSyntax {
            input: maps.relation(unpivot.input, origin)?,
            ids: maps.opt_expression_list(&unpivot.ids, origin)?,
            values: remap_opt_unpivot_values(&unpivot.values, maps, origin)?,
            variable_column_name: maps.symbol(unpivot.variable_column_name, origin)?,
            value_column_names: maps.symbol_list(unpivot.value_column_names.as_slice(), origin)?,
            include_nulls: unpivot.include_nulls,
        })),
        SurfaceRelationOp::TableSample {
            input,
            method,
            seed,
        } => Ok(SurfaceRelationOp::TableSample {
            input: maps.relation(*input, origin)?,
            method: remap_table_sample_method(method, maps, origin)?,
            seed: *seed,
        }),
        SurfaceRelationOp::StatSummary {
            site,
            input,
            statistics,
            resolved,
        } => Ok(SurfaceRelationOp::StatSummary {
            site: *site,
            input: maps.relation(*input, origin)?,
            statistics: maps.symbol_list(statistics.as_slice(), origin)?,
            resolved: remap_resolved_stat_columns(resolved, maps, origin)?,
        }),
        SurfaceRelationOp::StatDescribe {
            site,
            input,
            columns,
            resolved,
        } => Ok(SurfaceRelationOp::StatDescribe {
            site: *site,
            input: maps.relation(*input, origin)?,
            columns: maps.symbol_list(columns.as_slice(), origin)?,
            resolved: remap_resolved_stat_columns(resolved, maps, origin)?,
        }),
        SurfaceRelationOp::StatCrosstab {
            site,
            input,
            left_column,
            right_column,
            resolved,
        } => Ok(SurfaceRelationOp::StatCrosstab {
            site: *site,
            input: maps.relation(*input, origin)?,
            left_column: maps.symbol(*left_column, origin)?,
            right_column: maps.symbol(*right_column, origin)?,
            resolved: remap_resolved_stat_symbols(resolved, maps, origin)?,
        }),
        SurfaceRelationOp::StatCov {
            input,
            left_column,
            right_column,
        } => Ok(SurfaceRelationOp::StatCov {
            input: maps.relation(*input, origin)?,
            left_column: maps.symbol(*left_column, origin)?,
            right_column: maps.symbol(*right_column, origin)?,
        }),
        SurfaceRelationOp::StatCorr {
            input,
            left_column,
            right_column,
            method,
        } => Ok(SurfaceRelationOp::StatCorr {
            input: maps.relation(*input, origin)?,
            left_column: maps.symbol(*left_column, origin)?,
            right_column: maps.symbol(*right_column, origin)?,
            method: maps.symbol(*method, origin)?,
        }),
        SurfaceRelationOp::StatSampleBy {
            input,
            column,
            fractions,
            seed,
        } => Ok(SurfaceRelationOp::StatSampleBy {
            input: maps.relation(*input, origin)?,
            column: maps.expression(*column, origin)?,
            fractions: remap_sample_fractions(fractions.as_slice(), maps, origin)?,
            seed: *seed,
        }),
        SurfaceRelationOp::LateralView {
            input,
            generator,
            table_alias,
            column_aliases,
            outer,
        } => Ok(SurfaceRelationOp::LateralView {
            input: maps.opt_relation(*input, origin)?,
            generator: maps.expression(*generator, origin)?,
            table_alias: maps.symbol_list(table_alias.as_slice(), origin)?,
            column_aliases: maps.opt_symbol_vec(column_aliases, origin)?,
            outer: *outer,
        }),
        SurfaceRelationOp::Deduplicate {
            input,
            column_names,
            all_columns_as_keys,
            within_watermark,
        } => Ok(SurfaceRelationOp::Deduplicate {
            input: maps.relation(*input, origin)?,
            column_names: maps.symbol_list(column_names.as_slice(), origin)?,
            all_columns_as_keys: *all_columns_as_keys,
            within_watermark: *within_watermark,
        }),
        SurfaceRelationOp::MissingInputBoundary { input } => {
            Ok(SurfaceRelationOp::MissingInputBoundary {
                input: maps.relation(*input, origin)?,
            })
        }
    }
}

/// Remaps a slice of `SelectItem` entries using `maps`.
pub fn remap_select_items(
    items: &[SelectItem],
    maps: GraphIdMaps<'_>,
    origin: Origin,
) -> PlanResult<Vec<SelectItem>> {
    let mut out = Vec::with_capacity(items.len());
    let mut i = 0usize;
    while i < items.len() {
        out.push(remap_select_item(&items[i], maps, origin)?);
        i += 1;
    }
    Ok(out)
}

fn remap_select_item(
    item: &SelectItem,
    maps: GraphIdMaps<'_>,
    origin: Origin,
) -> PlanResult<SelectItem> {
    match item {
        SelectItem::Expression {
            expression,
            alias,
            metadata,
        } => Ok(SelectItem::Expression {
            expression: maps.expression(*expression, origin)?,
            alias: maps.opt_symbol(*alias, origin)?,
            metadata: maps.opt_metadata(metadata, origin)?,
        }),
        SelectItem::Wildcard {
            qualifier,
            plan_id,
            options,
        } => Ok(SelectItem::Wildcard {
            qualifier: maps.symbol_list(qualifier.as_slice(), origin)?,
            plan_id: *plan_id,
            options: remap_wildcard_options(options, maps, origin)?,
        }),
        SelectItem::Regex { pattern, plan_id } => Ok(SelectItem::Regex {
            pattern: maps.symbol(*pattern, origin)?,
            plan_id: *plan_id,
        }),
    }
}

fn remap_wildcard_replaces(
    replaces: &[WildcardReplaceColumn],
    maps: GraphIdMaps<'_>,
    origin: Origin,
) -> PlanResult<Vec<WildcardReplaceColumn>> {
    let mut out = Vec::with_capacity(replaces.len());
    let mut i = 0usize;
    while i < replaces.len() {
        let replace = &replaces[i];
        out.push(WildcardReplaceColumn {
            expression: maps.expression(replace.expression, origin)?,
            column_name: maps.symbol(replace.column_name, origin)?,
            as_keyword: replace.as_keyword,
        });
        i += 1;
    }
    Ok(out)
}

pub(crate) fn remap_wildcard_options(
    options: &WildcardOptions,
    maps: GraphIdMaps<'_>,
    origin: Origin,
) -> PlanResult<WildcardOptions> {
    let replace_columns = match &options.replace_columns {
        Some(replaces) => Some(remap_wildcard_replaces(replaces.as_slice(), maps, origin)?),
        None => None,
    };
    Ok(WildcardOptions {
        ilike_pattern: maps.opt_symbol(options.ilike_pattern, origin)?,
        exclude_columns: maps.opt_symbol_vec(&options.exclude_columns, origin)?,
        except_columns: maps.opt_symbol_vec(&options.except_columns, origin)?,
        replace_columns,
        rename_columns: maps.opt_symbol_pairs(&options.rename_columns, origin)?,
    })
}

fn remap_scan(scan: &Scan, maps: GraphIdMaps<'_>, origin: Origin) -> PlanResult<Scan> {
    let source = remap_scan_source(&scan.source, maps, origin)?;
    let snapshot = remap_scan_snapshot(&scan.snapshot, maps, origin)?;
    let read = remap_scan_read(&scan.read, maps, origin)?;
    Ok(Scan {
        site: scan.site,
        source,
        snapshot,
        read,
    })
}

fn remap_scan_source(
    source: &Deferred<SourceId, SourceSyntax>,
    maps: GraphIdMaps<'_>,
    origin: Origin,
) -> PlanResult<Deferred<SourceId, SourceSyntax>> {
    match source {
        Deferred::Ready(id) => Ok(Deferred::Ready(maps.source(*id, origin)?)),
        Deferred::Pending(syntax) => Ok(Deferred::Pending(remap_source_syntax(
            syntax, maps, origin,
        )?)),
    }
}

fn remap_source_syntax(
    syntax: &SourceSyntax,
    maps: GraphIdMaps<'_>,
    origin: Origin,
) -> PlanResult<SourceSyntax> {
    match syntax {
        SourceSyntax::NamedTable { name, options } => Ok(SourceSyntax::NamedTable {
            name: maps.symbol_list(name.as_slice(), origin)?,
            options: maps.source_options(options.as_slice(), origin)?,
        }),
        SourceSyntax::DataSource {
            format,
            schema,
            paths,
            options,
            predicates,
            is_streaming,
        } => Ok(SourceSyntax::DataSource {
            format: maps.opt_symbol(*format, origin)?,
            schema: maps.opt_schema(schema, origin)?,
            paths: maps.symbol_list(paths.as_slice(), origin)?,
            options: maps.source_options(options.as_slice(), origin)?,
            predicates: maps.expression_list(predicates.as_slice(), origin)?,
            is_streaming: *is_streaming,
        }),
        SourceSyntax::TableFunction {
            name,
            arguments,
            options,
        } => Ok(SourceSyntax::TableFunction {
            name: maps.symbol_list(name.as_slice(), origin)?,
            arguments: maps.call_arguments(arguments.as_slice(), origin)?,
            options: maps.source_options(options.as_slice(), origin)?,
        }),
        SourceSyntax::DynamicTable {
            name_expression,
            options,
        } => Ok(SourceSyntax::DynamicTable {
            name_expression: maps.expression(*name_expression, origin)?,
            options: maps.source_options(options.as_slice(), origin)?,
        }),
    }
}

fn remap_scan_snapshot(
    snapshot: &Deferred<Option<SnapshotId>, SnapshotSelector>,
    maps: GraphIdMaps<'_>,
    origin: Origin,
) -> PlanResult<Deferred<Option<SnapshotId>, SnapshotSelector>> {
    match snapshot {
        Deferred::Ready(None) => Ok(Deferred::Ready(None)),
        Deferred::Ready(Some(id)) => Ok(Deferred::Ready(Some(maps.snapshot(*id, origin)?))),
        Deferred::Pending(selector) => Ok(Deferred::Pending(remap_snapshot_selector(
            selector, maps, origin,
        )?)),
    }
}

fn remap_snapshot_selector(
    selector: &SnapshotSelector,
    maps: GraphIdMaps<'_>,
    origin: Origin,
) -> PlanResult<SnapshotSelector> {
    match selector {
        SnapshotSelector::Latest => Ok(SnapshotSelector::Latest),
        SnapshotSelector::Version(version) => Ok(SnapshotSelector::Version(*version)),
        SnapshotSelector::VersionExpression(id) => Ok(SnapshotSelector::VersionExpression(
            maps.expression(*id, origin)?,
        )),
        SnapshotSelector::TimestampMicroseconds(timestamp) => {
            Ok(SnapshotSelector::TimestampMicroseconds(*timestamp))
        }
        SnapshotSelector::TimestampExpression(id) => Ok(SnapshotSelector::TimestampExpression(
            maps.expression(*id, origin)?,
        )),
        SnapshotSelector::BranchOrTag(symbol) => {
            Ok(SnapshotSelector::BranchOrTag(maps.symbol(*symbol, origin)?))
        }
    }
}

fn remap_pushed_filters(
    filters: &[PushedFilter],
    maps: GraphIdMaps<'_>,
    origin: Origin,
) -> PlanResult<Vec<PushedFilter>> {
    let mut out = Vec::with_capacity(filters.len());
    let mut i = 0usize;
    while i < filters.len() {
        let filter = &filters[i];
        out.push(PushedFilter {
            expression: maps.expression(filter.expression, origin)?,
            exact: filter.exact,
        });
        i += 1;
    }
    Ok(out)
}

fn remap_scan_read(
    read: &Deferred<ScanRead>,
    maps: GraphIdMaps<'_>,
    origin: Origin,
) -> PlanResult<Deferred<ScanRead>> {
    match read {
        Deferred::Pending(()) => Ok(Deferred::pending()),
        Deferred::Ready(read) => Ok(Deferred::Ready(ScanRead {
            projection: read.projection.clone(),
            pushed_filters: remap_pushed_filters(read.pushed_filters.as_slice(), maps, origin)?,
            partition_count: read.partition_count,
            limit: read.limit,
            statistics: remap_scan_statistics(&read.statistics, maps, origin)?,
            is_file_scan: read.is_file_scan,
            wrap_input_file_metadata: read.wrap_input_file_metadata,
            optimize_row_group_partitions: read.optimize_row_group_partitions,
            supports_limit_pushdown: read.supports_limit_pushdown,
            output_ordering: maps.sort_orders(read.output_ordering.as_slice(), origin)?,
        })),
    }
}

fn remap_scan_statistics(
    statistics: &ScanStatistics,
    maps: GraphIdMaps<'_>,
    origin: Origin,
) -> PlanResult<ScanStatistics> {
    let mut columns = Vec::with_capacity(statistics.columns.len());
    let mut i = 0usize;
    while i < statistics.columns.len() {
        let col = statistics.columns[i];
        columns.push(ColumnStatistics {
            null_count: col.null_count,
            distinct_count: col.distinct_count,
            min_value: maps.opt_typed_value(col.min_value, origin)?,
            max_value: maps.opt_typed_value(col.max_value, origin)?,
            exact_min_max: col.exact_min_max,
        });
        i += 1;
    }
    Ok(ScanStatistics {
        relation: statistics.relation,
        columns,
    })
}

fn remap_seeded_random_columns(
    columns: &[SeededRandomColumn],
    maps: GraphIdMaps<'_>,
    origin: Origin,
) -> PlanResult<Vec<SeededRandomColumn>> {
    let mut out = Vec::with_capacity(columns.len());
    let mut i = 0usize;
    while i < columns.len() {
        out.push(SeededRandomColumn {
            name: maps.symbol(columns[i].name, origin)?,
            expression: maps.expression(columns[i].expression, origin)?,
        });
        i += 1;
    }
    Ok(out)
}

fn remap_resolved_stat_columns(
    resolved: &Deferred<Vec<(SymbolId, DataTypeId)>>,
    maps: GraphIdMaps<'_>,
    origin: Origin,
) -> PlanResult<Deferred<Vec<(SymbolId, DataTypeId)>>> {
    match resolved {
        Deferred::Pending(()) => Ok(Deferred::pending()),
        Deferred::Ready(columns) => {
            let mut out = Vec::with_capacity(columns.len());
            let mut i = 0usize;
            while i < columns.len() {
                out.push((
                    maps.symbol(columns[i].0, origin)?,
                    maps.data_type(columns[i].1, origin)?,
                ));
                i += 1;
            }
            Ok(Deferred::Ready(out))
        }
    }
}

fn remap_resolved_stat_symbols(
    resolved: &Deferred<Vec<SymbolId>>,
    maps: GraphIdMaps<'_>,
    origin: Origin,
) -> PlanResult<Deferred<Vec<SymbolId>>> {
    match resolved {
        Deferred::Pending(()) => Ok(Deferred::pending()),
        Deferred::Ready(symbols) => Ok(Deferred::Ready(
            maps.symbol_list(symbols.as_slice(), origin)?,
        )),
    }
}

fn remap_join_keys(
    keys: &[JoinKeyPair],
    maps: GraphIdMaps<'_>,
    origin: Origin,
) -> PlanResult<Vec<JoinKeyPair>> {
    let mut out = Vec::with_capacity(keys.len());
    let mut i = 0usize;
    while i < keys.len() {
        let pair = &keys[i];
        out.push(JoinKeyPair {
            left: maps.expression(pair.left, origin)?,
            right: maps.expression(pair.right, origin)?,
            null_safe: pair.null_safe,
        });
        i += 1;
    }
    Ok(out)
}

fn remap_join_condition(
    condition: &Deferred<JoinCondition, JoinCriteriaSyntax>,
    maps: GraphIdMaps<'_>,
    origin: Origin,
) -> PlanResult<Deferred<JoinCondition, JoinCriteriaSyntax>> {
    match condition {
        Deferred::Pending(JoinCriteriaSyntax::None) => {
            Ok(Deferred::Pending(JoinCriteriaSyntax::None))
        }
        Deferred::Pending(JoinCriteriaSyntax::Natural) => {
            Ok(Deferred::Pending(JoinCriteriaSyntax::Natural))
        }
        Deferred::Pending(JoinCriteriaSyntax::Using(names)) => Ok(Deferred::Pending(
            JoinCriteriaSyntax::Using(maps.symbol_list(names.as_slice(), origin)?),
        )),
        Deferred::Pending(JoinCriteriaSyntax::On(expr)) => Ok(Deferred::Pending(
            JoinCriteriaSyntax::On(maps.expression(*expr, origin)?),
        )),
        Deferred::Ready(cond) => Ok(Deferred::Ready(JoinCondition {
            equi_keys: remap_join_keys(cond.equi_keys.as_slice(), maps, origin)?,
            filter: maps.opt_expression(cond.filter, origin)?,
            null_aware: cond.null_aware,
        })),
    }
}

fn remap_aggregate_slot_mapping(
    mapping: &Option<AggregateSlotMapping>,
    maps: GraphIdMaps<'_>,
    origin: Origin,
) -> PlanResult<Option<AggregateSlotMapping>> {
    match mapping {
        Some(mapping) => Ok(Some(AggregateSlotMapping {
            flat_group_expressions: maps
                .expression_list(mapping.flat_group_expressions.as_slice(), origin)?,
            grouping_set_masks: mapping.grouping_set_masks.clone(),
            has_grouping_sets: mapping.has_grouping_sets,
            grouping_function_argument_slots: mapping.grouping_function_argument_slots.clone(),
            output_slots: mapping.output_slots.clone(),
        })),
        None => Ok(None),
    }
}

fn remap_window_items(
    items: &[WindowItem],
    maps: GraphIdMaps<'_>,
    origin: Origin,
) -> PlanResult<Vec<WindowItem>> {
    let mut out = Vec::with_capacity(items.len());
    let mut i = 0usize;
    while i < items.len() {
        let item = &items[i];
        out.push(WindowItem {
            expression: maps.expression(item.expression, origin)?,
            alias: maps.symbol(item.alias, origin)?,
        });
        i += 1;
    }
    Ok(out)
}

fn remap_resolved_pivot_values(
    values: &[ResolvedPivotValue],
    maps: GraphIdMaps<'_>,
    origin: Origin,
) -> PlanResult<Vec<ResolvedPivotValue>> {
    let mut out = Vec::with_capacity(values.len());
    let mut i = 0usize;
    while i < values.len() {
        let item = &values[i];
        out.push(ResolvedPivotValue {
            values: maps.typed_value_list(item.values.as_slice(), origin)?,
            alias: maps.symbol(item.alias, origin)?,
        });
        i += 1;
    }
    Ok(out)
}

fn remap_resolved_pivot(
    resolved: &Deferred<ResolvedPivotData>,
    maps: GraphIdMaps<'_>,
    origin: Origin,
) -> PlanResult<Deferred<ResolvedPivotData>> {
    match resolved {
        Deferred::Pending(()) => Ok(Deferred::pending()),
        Deferred::Ready(data) => Ok(Deferred::Ready(ResolvedPivotData {
            pivot_col_types: maps.data_type_list(data.pivot_col_types.as_slice(), origin)?,
            aggregate_names: maps.symbol_list(data.aggregate_names.as_slice(), origin)?,
            uses_pivot_first: data.uses_pivot_first,
            values: remap_resolved_pivot_values(data.values.as_slice(), maps, origin)?,
        })),
    }
}

fn remap_repartition_kind(
    kind: &RepartitionKind,
    maps: GraphIdMaps<'_>,
    origin: Origin,
) -> PlanResult<RepartitionKind> {
    match kind {
        RepartitionKind::RoundRobin => Ok(RepartitionKind::RoundRobin),
        RepartitionKind::Coalesce => Ok(RepartitionKind::Coalesce),
        RepartitionKind::Hash(exprs) => Ok(RepartitionKind::Hash(
            maps.expression_list(exprs.as_slice(), origin)?,
        )),
        RepartitionKind::Range { order } => Ok(RepartitionKind::Range {
            order: maps.sort_orders(order.as_slice(), origin)?,
        }),
        RepartitionKind::OptimizerRoundRobin => Ok(RepartitionKind::OptimizerRoundRobin),
        RepartitionKind::OptimizerHash {
            keys,
            preserve_order,
        } => Ok(RepartitionKind::OptimizerHash {
            keys: maps.expression_list(keys.as_slice(), origin)?,
            preserve_order: *preserve_order,
        }),
        RepartitionKind::LoweredCoalesce => Ok(RepartitionKind::LoweredCoalesce),
        RepartitionKind::Single { fetch } => Ok(RepartitionKind::Single { fetch: *fetch }),
        RepartitionKind::SortPreservingMerge { order, fetch } => {
            Ok(RepartitionKind::SortPreservingMerge {
                order: maps.sort_orders(order.as_slice(), origin)?,
                fetch: *fetch,
            })
        }
        RepartitionKind::KeyDistribution(exprs) => Ok(RepartitionKind::KeyDistribution(
            maps.expression_list(exprs.as_slice(), origin)?,
        )),
    }
}

fn remap_exchange_distribution(
    distribution: &ExchangeDistribution,
    maps: GraphIdMaps<'_>,
    origin: Origin,
) -> PlanResult<ExchangeDistribution> {
    match distribution {
        ExchangeDistribution::Single => Ok(ExchangeDistribution::Single),
        ExchangeDistribution::RoundRobin { partitions } => Ok(ExchangeDistribution::RoundRobin {
            partitions: *partitions,
        }),
        ExchangeDistribution::Hash { keys, partitions } => Ok(ExchangeDistribution::Hash {
            keys: maps.expression_list(keys.as_slice(), origin)?,
            partitions: *partitions,
        }),
    }
}

fn remap_cte_entries(
    ctes: &[(SymbolId, RelationId)],
    maps: GraphIdMaps<'_>,
    origin: Origin,
) -> PlanResult<Vec<(SymbolId, RelationId)>> {
    let mut out = Vec::with_capacity(ctes.len());
    let mut i = 0usize;
    while i < ctes.len() {
        let (name, rel) = ctes[i];
        out.push((maps.symbol(name, origin)?, maps.relation(rel, origin)?));
        i += 1;
    }
    Ok(out)
}

fn remap_with_relation_entries(
    references: &[(Option<i64>, RelationId)],
    maps: GraphIdMaps<'_>,
    origin: Origin,
) -> PlanResult<Vec<(Option<i64>, RelationId)>> {
    let mut out = Vec::with_capacity(references.len());
    let mut i = 0usize;
    while i < references.len() {
        let (plan_id, rel) = references[i];
        out.push((plan_id, maps.relation(rel, origin)?));
        i += 1;
    }
    Ok(out)
}

fn remap_named_parameter_entries(
    named: &[(SymbolId, ExpressionId)],
    maps: GraphIdMaps<'_>,
    origin: Origin,
) -> PlanResult<Vec<(SymbolId, ExpressionId)>> {
    let mut out = Vec::with_capacity(named.len());
    let mut i = 0usize;
    while i < named.len() {
        let (name, expr) = named[i];
        out.push((maps.symbol(name, origin)?, maps.expression(expr, origin)?));
        i += 1;
    }
    Ok(out)
}

fn remap_named_window_entries(
    windows: &[(SymbolId, WindowSpec)],
    maps: GraphIdMaps<'_>,
    origin: Origin,
) -> PlanResult<Vec<(SymbolId, WindowSpec)>> {
    let mut out = Vec::with_capacity(windows.len());
    let mut i = 0usize;
    while i < windows.len() {
        let (name, spec) = &windows[i];
        out.push((maps.symbol(*name, origin)?, maps.window_spec(spec, origin)?));
        i += 1;
    }
    Ok(out)
}

fn remap_pivot_values(
    values: &[PivotValueSyntax],
    maps: GraphIdMaps<'_>,
    origin: Origin,
) -> PlanResult<Vec<PivotValueSyntax>> {
    let mut out = Vec::with_capacity(values.len());
    let mut i = 0usize;
    while i < values.len() {
        let val = &values[i];
        out.push(PivotValueSyntax {
            values: maps.expression_list(val.values.as_slice(), origin)?,
            alias: maps.opt_symbol(val.alias, origin)?,
        });
        i += 1;
    }
    Ok(out)
}

fn remap_opt_unpivot_values(
    values: &Option<Vec<UnpivotValueSyntax>>,
    maps: GraphIdMaps<'_>,
    origin: Origin,
) -> PlanResult<Option<Vec<UnpivotValueSyntax>>> {
    match values {
        Some(list) => {
            let mut out = Vec::with_capacity(list.len());
            let mut i = 0usize;
            while i < list.len() {
                let val = &list[i];
                out.push(UnpivotValueSyntax {
                    columns: maps.expression_list(val.columns.as_slice(), origin)?,
                    alias: maps.opt_symbol(val.alias, origin)?,
                });
                i += 1;
            }
            Ok(Some(out))
        }
        None => Ok(None),
    }
}

fn remap_table_sample_method(
    method: &TableSampleMethod,
    maps: GraphIdMaps<'_>,
    origin: Origin,
) -> PlanResult<TableSampleMethod> {
    match method {
        TableSampleMethod::Percent(e) => {
            Ok(TableSampleMethod::Percent(maps.expression(*e, origin)?))
        }
        TableSampleMethod::Rows(e) => Ok(TableSampleMethod::Rows(maps.expression(*e, origin)?)),
        TableSampleMethod::Bucket {
            numerator,
            denominator,
        } => Ok(TableSampleMethod::Bucket {
            numerator: *numerator,
            denominator: *denominator,
        }),
    }
}

fn remap_value_replacements(
    replacements: &[ValueReplacement],
    maps: GraphIdMaps<'_>,
    origin: Origin,
) -> PlanResult<Vec<ValueReplacement>> {
    let mut out = Vec::with_capacity(replacements.len());
    let mut i = 0usize;
    while i < replacements.len() {
        let rep = &replacements[i];
        out.push(ValueReplacement {
            old_value: maps.typed_value(rep.old_value, origin)?,
            new_value: maps.typed_value(rep.new_value, origin)?,
        });
        i += 1;
    }
    Ok(out)
}

fn remap_sample_fractions(
    fractions: &[SampleFraction],
    maps: GraphIdMaps<'_>,
    origin: Origin,
) -> PlanResult<Vec<SampleFraction>> {
    let mut out = Vec::with_capacity(fractions.len());
    let mut i = 0usize;
    while i < fractions.len() {
        let frac = &fractions[i];
        out.push(SampleFraction {
            stratum: maps.typed_value(frac.stratum, origin)?,
            fraction_bits: frac.fraction_bits,
        });
        i += 1;
    }
    Ok(out)
}
