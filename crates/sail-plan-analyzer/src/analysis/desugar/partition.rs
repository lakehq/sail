// SPDX-License-Identifier: Apache-2.0

use alloc::string::String;
use alloc::vec::Vec;

use sail_plan_core::error::PlanResult;
use sail_plan_core::graph::{
    Deferred, Expression, ExpressionId, FunctionCall, MonotonicId, Origin, PlanGraph, Project,
    Relation, RelationId, RelationKind, SelectItem, SortOrderExpression, SparkPartitionId,
    SymbolId,
};
use sail_plan_core::rewrite::{ExpressionRewriter, rewrite_expression};

use crate::analysis::desugar::aggregate::{expression_contains_aggregate, is_aggregate_call};
use crate::analysis::desugar::helpers::{
    build_passthrough_items_by_index, derive_expression_name, make_indexed_unresolved_col,
    make_unresolved_col, push_usize_decimal,
};
use crate::analysis::desugar::scope::ScopedColumn;
use crate::analysis::helpers::rebuild_expression_with_mapped_children;

#[derive(Clone, Copy, PartialEq)]
#[cfg_attr(not(lean), derive(Eq))]
pub(crate) enum PartitionOpKind {
    SparkPartitionId,
    MonotonicId,
}

pub(crate) struct ExtractedAggregatePartitionOps {
    pub(crate) input: RelationId,
    pub(crate) grouping: Vec<ExpressionId>,
    pub(crate) aggregates: Vec<ExpressionId>,
    pub(crate) extracted_ops: Vec<(PartitionOpKind, SymbolId)>,
}

struct ExtractPartitionOpsRewriter {
    ops: Vec<(PartitionOpKind, SymbolId)>,
    reuse_existing: bool,
}

impl ExpressionRewriter for ExtractPartitionOpsRewriter {
    fn rewrite(
        &mut self,
        graph: &mut PlanGraph,
        id: ExpressionId,
        expression: Expression,
        mapped: &[Option<ExpressionId>],
    ) -> PlanResult<ExpressionId> {
        let origin = expression.origin;
        if is_aggregate_call(graph, id) {
            return Ok(id);
        }
        if let Some(call) = expression.kind.as_function_call()
            && call.arguments.is_empty()
            && let Some(kind) = classify_partition_op_call(graph, call)
        {
            if self.reuse_existing
                && let Some(existing) = find_existing_partition_op(self.ops.as_slice(), kind)
            {
                return make_unresolved_col(graph, existing, origin);
            }
            let column_name = intern_partition_op_column_name(graph, self.ops.len())?;
            self.ops.push((kind, column_name));
            return make_unresolved_col(graph, column_name, origin);
        }
        rebuild_expression_with_mapped_children(graph, expression.kind, mapped, origin)
    }
}

struct ReplaceExistingPartitionOpsRewriter<'a> {
    ops: &'a [(PartitionOpKind, SymbolId)],
}

impl ExpressionRewriter for ReplaceExistingPartitionOpsRewriter<'_> {
    fn rewrite(
        &mut self,
        graph: &mut PlanGraph,
        id: ExpressionId,
        expression: Expression,
        mapped: &[Option<ExpressionId>],
    ) -> PlanResult<ExpressionId> {
        let origin = expression.origin;
        if is_aggregate_call(graph, id) {
            return Ok(id);
        }
        if let Some(call) = expression.kind.as_function_call()
            && call.arguments.is_empty()
            && let Some(kind) = classify_partition_op_call(graph, call)
            && let Some(existing) = find_existing_partition_op(self.ops, kind)
        {
            return make_unresolved_col(graph, existing, origin);
        }
        rebuild_expression_with_mapped_children(graph, expression.kind, mapped, origin)
    }
}

pub(crate) fn replace_existing_partition_ops(
    graph: &mut PlanGraph,
    expr: ExpressionId,
    ops: &[(PartitionOpKind, SymbolId)],
) -> PlanResult<ExpressionId> {
    if ops.is_empty() {
        return Ok(expr);
    }
    let mut rewriter = ReplaceExistingPartitionOpsRewriter { ops };
    rewrite_expression(graph, expr, false, &mut rewriter)
}

pub(crate) fn extract_partition_ops_from_expr(
    graph: &mut PlanGraph,
    mut input: RelationId,
    expr: ExpressionId,
    origin: Origin,
) -> PlanResult<(RelationId, ExpressionId, usize)> {
    let mut rewriter = ExtractPartitionOpsRewriter {
        ops: Vec::new(),
        reuse_existing: false,
    };
    let rewritten = rewrite_expression(graph, expr, false, &mut rewriter)?;
    let count = rewriter.ops.len();
    for (kind, column_name) in rewriter.ops {
        input = wrap_partition_op_relation(graph, input, kind, column_name, origin)?;
    }
    Ok((input, rewritten, count))
}

pub(crate) fn extract_partition_ops_from_single_expr(
    graph: &mut PlanGraph,
    input: RelationId,
    expr: ExpressionId,
    origin: Origin,
) -> PlanResult<(RelationId, ExpressionId)> {
    let mut rewriter = ExtractPartitionOpsRewriter {
        ops: Vec::new(),
        reuse_existing: false,
    };
    let rewritten = rewrite_expression(graph, expr, false, &mut rewriter)?;
    let input = wrap_partition_op_list(graph, input, rewriter.ops, origin)?;
    Ok((input, rewritten))
}

pub(crate) fn extract_partition_ops_from_expr_list(
    graph: &mut PlanGraph,
    input: RelationId,
    expressions: Vec<ExpressionId>,
    origin: Origin,
) -> PlanResult<(RelationId, Vec<ExpressionId>, usize)> {
    let mut rewriter = ExtractPartitionOpsRewriter {
        ops: Vec::new(),
        reuse_existing: true,
    };
    let out_expressions = rewrite_expr_list_partition_ops(graph, expressions, &mut rewriter)?;
    let count = rewriter.ops.len();
    let input = wrap_partition_op_list(graph, input, rewriter.ops, origin)?;
    Ok((input, out_expressions, count))
}

pub(crate) fn extract_partition_ops_from_project(
    graph: &mut PlanGraph,
    input: RelationId,
    items: Vec<SelectItem>,
    origin: Origin,
) -> PlanResult<(RelationId, Vec<SelectItem>)> {
    let mut rewriter = ExtractPartitionOpsRewriter {
        ops: Vec::new(),
        reuse_existing: false,
    };
    let out_items = rewrite_project_partition_ops(graph, items, &mut rewriter)?;
    let input = wrap_partition_op_list(graph, input, rewriter.ops, origin)?;
    Ok((input, out_items))
}

pub(crate) fn extract_partition_ops_from_aggregate(
    graph: &mut PlanGraph,
    input: RelationId,
    grouping: Vec<ExpressionId>,
    aggregates: Vec<ExpressionId>,
    origin: Origin,
) -> PlanResult<ExtractedAggregatePartitionOps> {
    let mut rewriter = ExtractPartitionOpsRewriter {
        ops: Vec::new(),
        reuse_existing: true,
    };
    let out_grouping = rewrite_expr_list_partition_ops(graph, grouping, &mut rewriter)?;
    let extracted_ops = rewriter.ops.clone();
    let out_aggregates =
        replace_agg_partition_ops_list(graph, aggregates.as_slice(), extracted_ops.as_slice())?;
    let input = wrap_partition_op_list(graph, input, rewriter.ops, origin)?;
    Ok(ExtractedAggregatePartitionOps {
        input,
        grouping: out_grouping,
        aggregates: out_aggregates,
        extracted_ops,
    })
}

fn replace_agg_partition_ops_list(
    graph: &mut PlanGraph,
    aggregates: &[ExpressionId],
    extracted_ops: &[(PartitionOpKind, SymbolId)],
) -> PlanResult<Vec<ExpressionId>> {
    let mut out_aggs = Vec::with_capacity(aggregates.len());
    let mut i = 0usize;
    while i < aggregates.len() {
        let expr_id = aggregates[i];
        if expression_contains_aggregate(graph, expr_id) || extracted_ops.is_empty() {
            out_aggs.push(expr_id);
        } else {
            let rewritten = replace_existing_partition_ops(graph, expr_id, extracted_ops)?;
            out_aggs.push(rewritten);
        }
        i += 1;
    }
    Ok(out_aggs)
}

pub(crate) fn extract_partition_ops_from_sort_orders(
    graph: &mut PlanGraph,
    input: RelationId,
    orders: Vec<SortOrderExpression>,
    origin: Origin,
) -> PlanResult<(RelationId, Vec<SortOrderExpression>, usize)> {
    let mut rewriter = ExtractPartitionOpsRewriter {
        ops: Vec::new(),
        reuse_existing: false,
    };
    let mut out_orders = Vec::with_capacity(orders.len());
    for order in orders {
        let expression = rewrite_expression(graph, order.expression, false, &mut rewriter)?;
        out_orders.push(SortOrderExpression {
            expression,
            ascending: order.ascending,
            nulls_first: order.nulls_first,
            explicit_direction: order.explicit_direction,
            explicit_nulls: order.explicit_nulls,
        });
    }
    let count = rewriter.ops.len();
    let input = wrap_partition_op_list(graph, input, rewriter.ops, origin)?;
    Ok((input, out_orders, count))
}

pub(crate) fn trim_generate_partition_op_cols(
    graph: &mut PlanGraph,
    generated: RelationId,
    input_columns: &[ScopedColumn],
    extra_partition_cols: usize,
    generated_column_names: &[SymbolId],
    origin: Origin,
) -> PlanResult<RelationId> {
    let orig_len = input_columns.len();
    let mut restore_items =
        build_passthrough_items_by_index(graph, input_columns, orig_len, origin)?;
    let generated_start = orig_len + extra_partition_cols;
    let mut offset = 0usize;
    while offset < generated_column_names.len() {
        let column_name = generated_column_names[offset];
        let column_expr =
            make_indexed_unresolved_col(graph, column_name, generated_start + offset, origin)?;
        restore_items.push(SelectItem::Expression {
            expression: column_expr,
            alias: Some(column_name),
            metadata: None,
        });
        offset += 1;
    }
    graph.add_relation_detached(Relation::new(
        RelationKind::Project(Project {
            input: generated,
            items: restore_items,
        }),
        origin,
    ))
}

#[expect(clippy::explicit_counter_loop)]
fn rewrite_project_partition_ops(
    graph: &mut PlanGraph,
    items: Vec<SelectItem>,
    rewriter: &mut ExtractPartitionOpsRewriter,
) -> PlanResult<Vec<SelectItem>> {
    let mut out_items = Vec::with_capacity(items.len());
    let mut idx = 0usize;
    for item in items {
        match item {
            SelectItem::Expression {
                expression,
                alias,
                metadata,
            } => {
                let before_ops = rewriter.ops.len();
                let rewritten = rewrite_expression(graph, expression, false, rewriter)?;
                let out_alias = match alias {
                    Some(a) => Some(a),
                    None => {
                        if rewriter.ops.len() > before_ops {
                            Some(derive_expression_name(graph, expression, idx)?)
                        } else {
                            None
                        }
                    }
                };
                out_items.push(SelectItem::Expression {
                    expression: rewritten,
                    alias: out_alias,
                    metadata,
                });
            }
            other => out_items.push(other),
        }
        idx += 1;
    }
    Ok(out_items)
}

fn rewrite_expr_list_partition_ops(
    graph: &mut PlanGraph,
    expressions: Vec<ExpressionId>,
    rewriter: &mut ExtractPartitionOpsRewriter,
) -> PlanResult<Vec<ExpressionId>> {
    let mut out = Vec::with_capacity(expressions.len());
    for expr in expressions {
        out.push(rewrite_expression(graph, expr, false, rewriter)?);
    }
    Ok(out)
}

fn wrap_partition_op_list(
    graph: &mut PlanGraph,
    mut input: RelationId,
    ops: Vec<(PartitionOpKind, SymbolId)>,
    origin: Origin,
) -> PlanResult<RelationId> {
    for (kind, column_name) in ops {
        input = wrap_partition_op_relation(graph, input, kind, column_name, origin)?;
    }
    Ok(input)
}

fn wrap_partition_op_relation(
    graph: &mut PlanGraph,
    input: RelationId,
    kind: PartitionOpKind,
    column_name: SymbolId,
    origin: Origin,
) -> PlanResult<RelationId> {
    match kind {
        PartitionOpKind::SparkPartitionId => graph.add_relation_detached(Relation::new(
            RelationKind::SparkPartitionId(SparkPartitionId { input, column_name }),
            origin,
        )),
        PartitionOpKind::MonotonicId => graph.add_relation_detached(Relation::new(
            RelationKind::MonotonicId(MonotonicId { input, column_name }),
            origin,
        )),
    }
}

fn classify_partition_op_call(graph: &PlanGraph, call: &FunctionCall) -> Option<PartitionOpKind> {
    let Deferred::Pending(ref syntax) = call.function else {
        return None;
    };
    if syntax.name.len() != 1 {
        return None;
    }
    let name = graph.symbols().get(syntax.name[0])?;
    if name.eq_ignore_ascii_case("spark_partition_id") {
        Some(PartitionOpKind::SparkPartitionId)
    } else if name.eq_ignore_ascii_case("monotonically_increasing_id") {
        Some(PartitionOpKind::MonotonicId)
    } else {
        None
    }
}

fn find_existing_partition_op(
    ops: &[(PartitionOpKind, SymbolId)],
    kind: PartitionOpKind,
) -> Option<SymbolId> {
    let mut i = 0usize;
    while i < ops.len() {
        if ops[i].0 == kind {
            return Some(ops[i].1);
        }
        i += 1;
    }
    None
}

fn intern_partition_op_column_name(graph: &mut PlanGraph, index: usize) -> PlanResult<SymbolId> {
    let mut name = String::from("__sail_part_op_");
    push_usize_decimal(&mut name, index);
    graph.intern_symbol(name.as_str())
}
