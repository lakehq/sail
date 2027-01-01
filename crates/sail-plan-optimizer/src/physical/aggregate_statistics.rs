// SPDX-License-Identifier: Apache-2.0
// SPDX-FileNotice: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements. See the NOTICE file distributed with this work for additional information regarding copyright ownership.
// SPDX-FileComment: Credit: https://github.com/apache/datafusion/blob/56.0.0/datafusion/physical-optimizer/src/aggregate_statistics.rs
// SPDX-FileAttributionText: Notice: https://github.com/apache/datafusion/blob/56.0.0/NOTICE.txt

use alloc::vec;
use alloc::vec::Vec;

use sail_plan_core::error::PlanResult;
use sail_plan_core::graph::{
    ColumnReference, DataType, Deferred, Expression, ExpressionId, ExpressionKind,
    ExpressionProperties, Field, Origin, PlanGraph, Relation, RelationId, RelationKind,
    RelationSchema, ScanRead, StatisticPrecision, TypedValue, Value, Values,
};
use sail_plan_core::rewrite::{RelationRewriter, require_mapped_relation, rewrite_relations};
use sail_plan_macro::rule;

use crate::logical::helpers::{find_function_primitive_name, remap_relation_children};

/// Replaces ungrouped aggregates over scans with exact table/column statistics (`COUNT(*)`,
/// `COUNT(col)`, `MIN(col)`, `MAX(col)`) with a single-row `Values` relation.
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
    ),
    preserves(),
)]
pub struct AggregateStatistics;

impl AggregateStatistics {
    fn run(&self, graph: PlanGraph) -> PlanResult<PlanGraph> {
        if !graph.context().planning.enable_aggregate_statistics {
            return Ok(graph);
        }
        let mut rewriter = AggregateStatisticsRewriter;
        rewrite_relations(graph, &mut rewriter)
    }
}

struct AggregateStatisticsRewriter;

impl RelationRewriter for AggregateStatisticsRewriter {
    fn rewrite(
        &mut self,
        graph: &mut PlanGraph,
        id: RelationId,
        relation: Relation,
        mapped: &[Option<RelationId>],
    ) -> PlanResult<RelationId> {
        let origin = relation.origin;
        if let RelationKind::Aggregate(agg) = &relation.kind
            && agg.grouping.is_empty()
            && !agg.aggregates.is_empty()
        {
            let mapped_input = require_mapped_relation(mapped, agg.input, origin)?;
            if let Some(row_exprs) = try_evaluate_from_scan_stats(
                graph,
                mapped_input,
                agg.aggregates.as_slice(),
                &relation.schema,
                origin,
            )? {
                return graph.add_relation_detached(Relation {
                    kind: RelationKind::Values(Values {
                        rows: vec![row_exprs],
                    }),
                    schema: relation.schema,
                    origin,
                });
            }
        }
        remap_relation_children(graph, id, relation, mapped)
    }
}

fn resolve_stat_col_idx(
    input_schema: &RelationSchema,
    col_map: &[Option<usize>],
    attr_id: sail_plan_core::graph::AttributeId,
) -> Option<usize> {
    let idx = find_attr_index(input_schema, attr_id)?;
    if idx < col_map.len() {
        col_map[idx]
    } else {
        None
    }
}

fn eval_count_from_stats(
    graph: &PlanGraph,
    call: &sail_plan_core::graph::FunctionCall,
    total_rows: u64,
    input_schema: &RelationSchema,
    col_map: &[Option<usize>],
    scan_read: &ScanRead,
) -> Option<u64> {
    if call.arguments.is_empty() {
        return Some(total_rows);
    }
    if call.arguments.len() != 1 {
        return None;
    }
    let arg_id = call.arguments[0].expression;
    let arg_expr = graph.expression(arg_id)?;
    match &arg_expr.kind {
        ExpressionKind::Literal(tv) => {
            if tv.value.is_none() {
                Some(0)
            } else {
                Some(total_rows)
            }
        }
        ExpressionKind::Column(ColumnReference::Resolved(attr_id)) => {
            let col_idx = resolve_stat_col_idx(input_schema, col_map, *attr_id)?;
            if col_idx >= scan_read.statistics.columns.len() {
                return None;
            }
            match scan_read.statistics.columns[col_idx].null_count {
                StatisticPrecision::Exact(nulls) if nulls <= total_rows => Some(total_rows - nulls),
                _ => None,
            }
        }
        _ => None,
    }
}

fn eval_min_max_from_stats(
    graph: &PlanGraph,
    call: &sail_plan_core::graph::FunctionCall,
    is_min: bool,
    total_rows: u64,
    out_field: &Field,
    input_schema: &RelationSchema,
    col_map: &[Option<usize>],
    scan_read: &ScanRead,
) -> Option<TypedValue> {
    if call.arguments.len() != 1 {
        return None;
    }
    let arg_id = call.arguments[0].expression;
    let arg_expr = graph.expression(arg_id)?;
    let ExpressionKind::Column(ColumnReference::Resolved(attr_id)) = arg_expr.kind else {
        return None;
    };
    let col_idx = resolve_stat_col_idx(input_schema, col_map, attr_id)?;
    if col_idx >= scan_read.statistics.columns.len() {
        return None;
    }
    let col_stats = &scan_read.statistics.columns[col_idx];
    if !col_stats.exact_min_max {
        return None;
    }
    if total_rows == 0 {
        return Some(TypedValue {
            data_type: out_field.data_type,
            value: None,
        });
    }
    let bound = if is_min {
        col_stats.min_value
    } else {
        col_stats.max_value
    }?;
    if bound.data_type != out_field.data_type {
        return None;
    }
    Some(bound)
}

fn eval_single_agg_from_stats(
    graph: &mut PlanGraph,
    agg_expr_id: ExpressionId,
    out_field: Field,
    total_rows: u64,
    input_schema: &RelationSchema,
    col_map: &[Option<usize>],
    scan_read: &ScanRead,
) -> PlanResult<Option<(TypedValue, Field)>> {
    let Some(expr) = graph.expression(agg_expr_id).cloned() else {
        return Ok(None);
    };
    let ExpressionKind::FunctionCall(call) = expr.kind else {
        return Ok(None);
    };
    if call.is_distinct || call.filter.is_some() || !call.order_by.is_empty() {
        return Ok(None);
    }
    let Some(prim) = find_function_primitive_name(graph, agg_expr_id) else {
        return Ok(None);
    };
    if prim == "spark.agg.count" {
        let Some(n) =
            eval_count_from_stats(graph, &call, total_rows, input_schema, col_map, scan_read)
        else {
            return Ok(None);
        };
        let val = match graph.data_type(out_field.data_type) {
            Some(DataType::Int64) => Value::Int64(n as i64),
            Some(DataType::UInt64) => Value::UInt64(n),
            _ => return Ok(None),
        };
        let val_id = graph.add_value(val)?;
        Ok(Some((
            TypedValue {
                data_type: out_field.data_type,
                value: Some(val_id),
            },
            out_field,
        )))
    } else if prim == "spark.agg.min" || prim == "spark.agg.max" {
        let is_min = prim == "spark.agg.min";
        let Some(tv) = eval_min_max_from_stats(
            graph,
            &call,
            is_min,
            total_rows,
            &out_field,
            input_schema,
            col_map,
            scan_read,
        ) else {
            return Ok(None);
        };
        Ok(Some((tv, out_field)))
    } else {
        Ok(None)
    }
}

fn collect_stats_literal_values(
    graph: &mut PlanGraph,
    aggregates: &[ExpressionId],
    out_schema: &RelationSchema,
    total_rows: u64,
    input_schema: &RelationSchema,
    col_map: &[Option<usize>],
    scan_read: &ScanRead,
) -> PlanResult<Option<Vec<(TypedValue, Field)>>> {
    let mut literal_values: Vec<(TypedValue, Field)> = Vec::with_capacity(aggregates.len());
    let mut ok = true;
    let mut i = 0usize;
    while ok && i < aggregates.len() {
        let out_field = out_schema.attributes[i].field.clone();
        match eval_single_agg_from_stats(
            graph,
            aggregates[i],
            out_field,
            total_rows,
            input_schema,
            col_map,
            scan_read,
        )? {
            Some(entry) => literal_values.push(entry),
            None => ok = false,
        }
        i += 1;
    }
    if ok {
        Ok(Some(literal_values))
    } else {
        Ok(None)
    }
}

fn build_stats_literal_exprs(
    graph: &mut PlanGraph,
    literal_values: Vec<(TypedValue, Field)>,
    origin: Origin,
) -> PlanResult<Vec<ExpressionId>> {
    let mut exprs = Vec::with_capacity(literal_values.len());
    for (tv, field) in literal_values {
        let expr_id = graph.add_expression(Expression {
            kind: ExpressionKind::Literal(tv),
            field: Deferred::Ready(field),
            properties: Deferred::Ready(ExpressionProperties::constant_total()),
            origin,
        })?;
        exprs.push(expr_id);
    }
    Ok(exprs)
}

fn try_evaluate_from_scan_stats(
    graph: &mut PlanGraph,
    input: RelationId,
    aggregates: &[ExpressionId],
    output_schema: &Deferred<RelationSchema>,
    origin: Origin,
) -> PlanResult<Option<Vec<ExpressionId>>> {
    let Deferred::Ready(out_schema) = output_schema else {
        return Ok(None);
    };
    if out_schema.attributes.len() != aggregates.len() {
        return Ok(None);
    }
    let (scan_read, col_map) = match find_exact_scan_with_column_map(graph, input) {
        Some(found) => found,
        None => return Ok(None),
    };
    if !scan_read.pushed_filters.is_empty() || scan_read.limit.is_some() {
        return Ok(None);
    }
    let StatisticPrecision::Exact(total_rows) = scan_read.statistics.relation.row_count else {
        return Ok(None);
    };
    let input_schema = match graph.relation_schema(input) {
        Some(s) => s.clone(),
        None => return Ok(None),
    };

    let Some(literal_values) = collect_stats_literal_values(
        graph,
        aggregates,
        out_schema,
        total_rows,
        &input_schema,
        col_map.as_slice(),
        &scan_read,
    )?
    else {
        return Ok(None);
    };

    let exprs = build_stats_literal_exprs(graph, literal_values, origin)?;
    Ok(Some(exprs))
}

fn build_projected_col_map(proj: &[u32], col_count: usize) -> Vec<Option<usize>> {
    let mut map = Vec::with_capacity(col_count);
    let mut i = 0usize;
    while i < col_count {
        let source_idx = if i < proj.len() {
            Some(proj[i] as usize)
        } else {
            None
        };
        map.push(source_idx);
        i += 1;
    }
    map
}

fn build_identity_col_map(col_count: usize) -> Vec<Option<usize>> {
    let mut map = Vec::with_capacity(col_count);
    let mut i = 0usize;
    while i < col_count {
        map.push(Some(i));
        i += 1;
    }
    map
}

fn build_scan_col_map(read: &ScanRead, col_count: usize) -> Vec<Option<usize>> {
    match &read.projection {
        Some(proj) => build_projected_col_map(proj.as_slice(), col_count),
        None => build_identity_col_map(col_count),
    }
}

fn find_exact_scan_with_column_map(
    graph: &PlanGraph,
    id: RelationId,
) -> Option<(ScanRead, Vec<Option<usize>>)> {
    let relation = graph.relation(id)?;
    match &relation.kind {
        RelationKind::Scan(scan) => {
            let Deferred::Ready(read) = &scan.read else {
                return None;
            };
            let Deferred::Ready(schema) = &relation.schema else {
                return None;
            };
            let map = build_scan_col_map(read, schema.attributes.len());
            Some((read.clone(), map))
        }
        RelationKind::SubqueryAlias(alias) => find_exact_scan_with_column_map(graph, alias.input),
        RelationKind::Cooperative(coop) => find_exact_scan_with_column_map(graph, coop.input),
        RelationKind::Repartition(rep) => find_exact_scan_with_column_map(graph, rep.input),
        RelationKind::Sort(sort) if sort.fetch.is_none() => {
            find_exact_scan_with_column_map(graph, sort.input)
        }
        _ => None,
    }
}

fn find_attr_index(
    schema: &RelationSchema,
    attr_id: sail_plan_core::graph::AttributeId,
) -> Option<usize> {
    let mut i = 0usize;
    while i < schema.attributes.len() {
        if schema.attributes[i].id == attr_id {
            return Some(i);
        }
        i += 1;
    }
    None
}
