// SPDX-License-Identifier: Apache-2.0

use alloc::string::String;
use alloc::vec;
use alloc::vec::Vec;

use sail_plan_core::error::{PlanError, PlanResult};
use sail_plan_core::graph::{
    Aggregate, AggregateMode, AliasSyntax, BinaryOperator, CallArgument, CaseExpression,
    ColumnReference, DataType, DataTypeId, Deferred, Expression, ExpressionId, ExpressionKind,
    Filter, FunctionCall, Generate, Origin, PivotSyntax, PivotValueSyntax, PlanGraph, Project,
    Relation, RelationId, RelationKind, ResolvedPivotData, ResolvedPivotValue, SelectItem,
    SymbolId, TypedValue, UnaryOperator, UnpivotSyntax, UnpivotValueSyntax, Value,
};
use sail_plan_core::rewrite::{
    ExpressionRewriter, require_mapped_expression, require_mapped_relation, rewrite_expression,
};

use crate::analysis::desugar::DesugarPlanRelationRewriter;
use crate::analysis::desugar::aggregate::is_aggregate_call;
use crate::analysis::desugar::grouping::unwrap_grouping_aliases;
use crate::analysis::desugar::helpers::{
    contains_symbol, derive_expression_name, make_indexed_unresolved_col, make_unresolved_col,
    push_i64_decimal, push_u64_decimal, push_usize_decimal, strip_top_alias_expr,
};
use crate::analysis::desugar::scope::{ScopeInfo, ScopedColumn, require_scope};
use crate::analysis::desugar::surface::build_any_not_null_predicate;
use crate::analysis::helpers::rebuild_expression_with_mapped_children;

struct PivotAggregates {
    expressions: Vec<ExpressionId>,
    aliases: Vec<Option<SymbolId>>,
    names: Vec<SymbolId>,
}

impl PivotAggregates {
    fn new() -> Self {
        Self {
            expressions: Vec::new(),
            aliases: Vec::new(),
            names: Vec::new(),
        }
    }

    fn push(&mut self, expression: ExpressionId, alias: Option<SymbolId>, name: SymbolId) {
        self.expressions.push(expression);
        self.aliases.push(alias);
        self.names.push(name);
    }
}

#[derive(Clone, Copy)]
struct PivotSyntaxContext<'a> {
    pivot_columns: &'a [ExpressionId],
    aggregate_expressions: &'a [ExpressionId],
    input_scope: &'a ScopeInfo,
    origin: Origin,
}

#[derive(Clone, Copy)]
struct ResolvedPivotContext<'a> {
    aggregate_names: &'a [SymbolId],
    uses_pivot_first: bool,
    pivot_columns: &'a [ExpressionId],
    aggregate_expressions: &'a [ExpressionId],
    origin: Origin,
}

#[derive(Clone, Copy)]
struct ResolvedPivotValueSpec {
    value_alias: SymbolId,
    condition: ExpressionId,
    row_present: Option<ExpressionId>,
    force_ignore_nulls: bool,
}

#[derive(Clone, Copy)]
struct UnpivotProjectionSpec<'a> {
    mapped_input: RelationId,
    stack_call: ExpressionId,
    ids: &'a [ExpressionId],
    variable_column_name: SymbolId,
    value_column_names: &'a [SymbolId],
    include_nulls: bool,
    origin: Origin,
}

struct PivotFilterRewriter {
    condition: ExpressionId,
    force_ignore_nulls: bool,
}

fn merge_pivot_filter_condition(
    graph: &mut PlanGraph,
    existing: Option<ExpressionId>,
    condition: ExpressionId,
    origin: Origin,
) -> PlanResult<ExpressionId> {
    match existing {
        Some(existing) => graph.add_expression(Expression::new(
            ExpressionKind::Binary {
                operator: BinaryOperator::And,
                left: existing,
                right: condition,
            },
            origin,
        )),
        None => Ok(condition),
    }
}

fn apply_pivot_ignore_nulls(
    graph: &mut PlanGraph,
    call: &mut FunctionCall,
    force_ignore_nulls: bool,
    origin: Origin,
) -> PlanResult<()> {
    let should_apply = force_ignore_nulls && is_first_or_last_call(graph, call);
    if !should_apply {
        return Ok(());
    }
    if call.arguments.len() >= 2 {
        let bool_type = graph.add_data_type(DataType::Boolean)?;
        let true_value = graph.add_value(Value::Boolean(true))?;
        let true_expr = graph.add_expression(Expression::new(
            ExpressionKind::Literal(TypedValue {
                data_type: bool_type,
                value: Some(true_value),
            }),
            origin,
        ))?;
        call.arguments[1].expression = true_expr;
    } else if call.ignore_nulls.is_none() {
        call.ignore_nulls = Some(true);
    }
    Ok(())
}

fn sync_pending_pivot_syntax(
    call: &mut FunctionCall,
    merged: ExpressionId,
    force_ignore_nulls: bool,
) {
    if let Deferred::Pending(ref mut syntax) = call.function {
        syntax.filter = Some(merged);
        if force_ignore_nulls && call.ignore_nulls == Some(true) {
            syntax.ignore_nulls = Some(true);
        }
    }
}

impl ExpressionRewriter for PivotFilterRewriter {
    fn rewrite(
        &mut self,
        graph: &mut PlanGraph,
        id: ExpressionId,
        expression: Expression,
        mapped: &[Option<ExpressionId>],
    ) -> PlanResult<ExpressionId> {
        let origin = expression.origin;
        match expression.kind.into_function_call() {
            Ok(mut call) => {
                if is_aggregate_call(graph, id) {
                    let merged =
                        merge_pivot_filter_condition(graph, call.filter, self.condition, origin)?;
                    apply_pivot_ignore_nulls(graph, &mut call, self.force_ignore_nulls, origin)?;
                    call.site = graph.allocate_site_id()?;
                    call.filter = Some(merged);
                    sync_pending_pivot_syntax(&mut call, merged, self.force_ignore_nulls);
                    graph
                        .add_expression(Expression::new(ExpressionKind::FunctionCall(call), origin))
                } else {
                    call.site = graph.allocate_site_id()?;
                    call.arguments =
                        remap_pivot_call_args(call.arguments.as_slice(), mapped, origin)?;
                    graph
                        .add_expression(Expression::new(ExpressionKind::FunctionCall(call), origin))
                }
            }
            Err(other) => rebuild_expression_with_mapped_children(graph, other, mapped, origin),
        }
    }
}

impl DesugarPlanRelationRewriter {
    pub(crate) fn desugar_pivot(
        &self,
        graph: &mut PlanGraph,
        pivot: PivotSyntax,
        mapped: &[Option<RelationId>],
        origin: Origin,
    ) -> PlanResult<(RelationId, ScopeInfo)> {
        let input_scope = require_scope(self.scopes.as_slice(), pivot.input, origin)?;
        let pivot_columns =
            self.desugar_expr_list(graph, pivot.columns.as_slice(), &input_scope)?;
        let aggregate_expressions =
            self.desugar_expr_list(graph, pivot.aggregate.as_slice(), &input_scope)?;
        let raw_grouping = match pivot.grouping {
            Some(g) => g,
            None => {
                let used = collect_pivot_referenced_columns(
                    graph,
                    pivot_columns.as_slice(),
                    aggregate_expressions.as_slice(),
                );
                infer_pivot_grouping_columns(
                    graph,
                    input_scope.columns.as_slice(),
                    used.as_slice(),
                    self.case_sensitive,
                    origin,
                )?
            }
        };
        let pivot_aggregates = match pivot.resolved {
            Deferred::Ready(resolved) => build_resolved_pivot_aggregates(
                graph,
                &resolved,
                pivot_columns.as_slice(),
                aggregate_expressions.as_slice(),
                origin,
            )?,
            Deferred::Pending(_) => {
                let context = PivotSyntaxContext {
                    pivot_columns: pivot_columns.as_slice(),
                    aggregate_expressions: aggregate_expressions.as_slice(),
                    input_scope: &input_scope,
                    origin,
                };
                self.build_pivot_aggregates(graph, pivot.values.as_slice(), context)?
            }
        };
        let grouping_unwrapped = unwrap_grouping_aliases(graph, raw_grouping.as_slice());
        let combined_aggregates = build_pivot_aggregate_items(
            graph,
            raw_grouping.as_slice(),
            pivot_aggregates.expressions.as_slice(),
            pivot_aggregates.aliases.as_slice(),
            origin,
        )?;
        let aggregate_aliases = vec![None; combined_aggregates.len()];
        let synthetic_aggregate = Aggregate {
            input: pivot.input,
            grouping: grouping_unwrapped,
            aggregates: combined_aggregates,
            aggregate_aliases,
            having: None,
            with_grouping_expressions: false,
            mode: AggregateMode::Single,
            limit: None,
            slot_mapping: None,
        };
        self.desugar_aggregate(graph, synthetic_aggregate, mapped, origin)
    }

    fn build_pivot_aggregates(
        &self,
        graph: &mut PlanGraph,
        values: &[PivotValueSyntax],
        context: PivotSyntaxContext<'_>,
    ) -> PlanResult<PivotAggregates> {
        let mut out = PivotAggregates::new();
        for value in values {
            self.build_single_pivot_value_aggs(graph, value, context, &mut out)?;
        }
        Ok(out)
    }

    fn build_single_pivot_value_aggs(
        &self,
        graph: &mut PlanGraph,
        value: &PivotValueSyntax,
        context: PivotSyntaxContext<'_>,
        out: &mut PivotAggregates,
    ) -> PlanResult<()> {
        let value_expressions =
            self.desugar_expr_list(graph, value.values.as_slice(), context.input_scope)?;
        let condition = build_pivot_match_condition(
            graph,
            context.pivot_columns,
            value_expressions.as_slice(),
            context.origin,
        )?;
        append_filtered_pivot_aggs(
            graph,
            context,
            value_expressions.as_slice(),
            condition,
            value.alias,
            out,
        )
    }

    pub(crate) fn desugar_unpivot(
        &self,
        graph: &mut PlanGraph,
        unpivot: UnpivotSyntax,
        mapped: &[Option<RelationId>],
        origin: Origin,
    ) -> PlanResult<(RelationId, ScopeInfo)> {
        let mapped_input = require_mapped_relation(mapped, unpivot.input, origin)?;
        let input_scope = require_scope(self.scopes.as_slice(), unpivot.input, origin)?;
        let ids = match unpivot.ids {
            Some(ids) => self.desugar_expr_list(graph, ids.as_slice(), &input_scope)?,
            None => Vec::new(),
        };
        let values = match unpivot.values {
            Some(v) => v,
            None => return Err(PlanError::UnsupportedSyntax { origin }),
        };
        let value_column_count = unpivot.value_column_names.len();
        let stack_call = self.build_unpivot_stack_call(
            graph,
            values.as_slice(),
            value_column_count,
            &input_scope,
            origin,
        )?;
        let projection_spec = UnpivotProjectionSpec {
            mapped_input,
            stack_call,
            ids: ids.as_slice(),
            variable_column_name: unpivot.variable_column_name,
            value_column_names: unpivot.value_column_names.as_slice(),
            include_nulls: unpivot.include_nulls,
            origin,
        };
        build_unpivot_projection(graph, projection_spec)
    }

    fn build_unpivot_stack_call(
        &self,
        graph: &mut PlanGraph,
        values: &[UnpivotValueSyntax],
        value_column_count: usize,
        input_scope: &ScopeInfo,
        origin: Origin,
    ) -> PlanResult<ExpressionId> {
        let row_count = values.len();
        let int32_type = graph.add_data_type(DataType::Int32)?;
        let utf8_type = graph.add_data_type(DataType::Utf8)?;
        let count_value = graph.add_value(Value::Int32(row_count as i32))?;
        let count_expr = graph.add_expression(Expression::new(
            ExpressionKind::Literal(TypedValue {
                data_type: int32_type,
                value: Some(count_value),
            }),
            origin,
        ))?;
        let mut stack_arguments = Vec::with_capacity(1 + row_count * (1 + value_column_count));
        stack_arguments.push(CallArgument {
            name: None,
            expression: count_expr,
        });
        self.append_unpivot_stack_args(
            graph,
            values,
            utf8_type,
            input_scope,
            origin,
            &mut stack_arguments,
        )?;
        let stack_symbol = graph.intern_symbol("stack")?;
        graph.add_system_call(
            stack_symbol,
            stack_arguments,
            false,
            None,
            None,
            Vec::new(),
            origin,
        )
    }

    fn append_unpivot_stack_args(
        &self,
        graph: &mut PlanGraph,
        values: &[UnpivotValueSyntax],
        utf8_type: DataTypeId,
        input_scope: &ScopeInfo,
        origin: Origin,
        stack_arguments: &mut Vec<CallArgument>,
    ) -> PlanResult<()> {
        for value in values {
            self.append_single_unpivot_value(
                graph,
                value,
                utf8_type,
                input_scope,
                origin,
                stack_arguments,
            )?;
        }
        Ok(())
    }

    fn append_single_unpivot_value(
        &self,
        graph: &mut PlanGraph,
        value: &UnpivotValueSyntax,
        utf8_type: DataTypeId,
        input_scope: &ScopeInfo,
        origin: Origin,
        stack_arguments: &mut Vec<CallArgument>,
    ) -> PlanResult<()> {
        let variable_symbol = match value.alias {
            Some(alias) => alias,
            None => match value.columns.first() {
                Some(&column_expr) => derive_expression_name(graph, column_expr, 0)?,
                None => graph.intern_symbol("var")?,
            },
        };
        let variable_value = graph.add_value(Value::Utf8(variable_symbol))?;
        let variable_literal = graph.add_expression(Expression::new(
            ExpressionKind::Literal(TypedValue {
                data_type: utf8_type,
                value: Some(variable_value),
            }),
            origin,
        ))?;
        let desugared_columns =
            self.desugar_expr_list(graph, value.columns.as_slice(), input_scope)?;
        stack_arguments.push(CallArgument {
            name: None,
            expression: variable_literal,
        });
        for column in desugared_columns {
            stack_arguments.push(CallArgument {
                name: None,
                expression: column,
            });
        }
        Ok(())
    }
}

fn build_resolved_pivot_aggregates(
    graph: &mut PlanGraph,
    resolved: &ResolvedPivotData,
    pivot_columns: &[ExpressionId],
    aggregate_expressions: &[ExpressionId],
    origin: Origin,
) -> PlanResult<PivotAggregates> {
    let context = ResolvedPivotContext {
        aggregate_names: resolved.aggregate_names.as_slice(),
        uses_pivot_first: resolved.uses_pivot_first,
        pivot_columns,
        aggregate_expressions,
        origin,
    };
    let mut out = PivotAggregates::new();
    let mut i = 0usize;
    while i < resolved.values.len() {
        build_resolved_pivot_value(graph, &resolved.values[i], context, &mut out)?;
        i += 1;
    }
    Ok(out)
}

fn build_resolved_pivot_value(
    graph: &mut PlanGraph,
    value: &ResolvedPivotValue,
    context: ResolvedPivotContext<'_>,
    out: &mut PivotAggregates,
) -> PlanResult<()> {
    let condition = build_resolved_pivot_condition(
        graph,
        context.pivot_columns,
        value.values.as_slice(),
        context.uses_pivot_first,
        context.origin,
    )?;
    let row_present = if context.uses_pivot_first {
        Some(build_pivot_row_present_expr(
            graph,
            condition,
            context.origin,
        )?)
    } else {
        None
    };
    let spec = ResolvedPivotValueSpec {
        value_alias: value.alias,
        condition,
        row_present,
        force_ignore_nulls: !context.uses_pivot_first,
    };
    append_resolved_pivot_aggs_for_value(graph, spec, context, out)
}

fn append_resolved_pivot_aggs_for_value(
    graph: &mut PlanGraph,
    spec: ResolvedPivotValueSpec,
    context: ResolvedPivotContext<'_>,
    out: &mut PivotAggregates,
) -> PlanResult<()> {
    let single_aggregate = context.aggregate_expressions.len() == 1;
    let mut agg_idx = 0usize;
    while agg_idx < context.aggregate_expressions.len() {
        let raw_agg = strip_top_alias_expr(graph, context.aggregate_expressions[agg_idx]);
        let filtered = inject_pivot_filter_expr(
            graph,
            raw_agg,
            spec.condition,
            spec.force_ignore_nulls,
            context.origin,
        )?;
        let guarded = wrap_pivot_row_present(graph, filtered, spec.row_present, context.origin)?;
        let column_name = format_resolved_pivot_col_name(
            graph,
            spec.value_alias,
            context.aggregate_names,
            agg_idx,
            single_aggregate,
            context.origin,
        )?;
        out.push(guarded, Some(column_name), column_name);
        agg_idx += 1;
    }
    Ok(())
}

fn append_filtered_pivot_aggs(
    graph: &mut PlanGraph,
    context: PivotSyntaxContext<'_>,
    value_expressions: &[ExpressionId],
    condition: ExpressionId,
    alias: Option<SymbolId>,
    out: &mut PivotAggregates,
) -> PlanResult<()> {
    for (agg_idx, &agg_expr) in context.aggregate_expressions.iter().enumerate() {
        let filtered = apply_pivot_filter_to_agg(graph, agg_expr, condition, context.origin)?;
        let name = match alias {
            Some(a) => a,
            None => format_pivot_value_name(
                graph,
                value_expressions,
                agg_expr,
                context.aggregate_expressions.len() > 1,
                out.names.len() + agg_idx,
                context.origin,
            )?,
        };
        out.push(filtered, Some(name), name);
    }
    Ok(())
}

fn build_pivot_match_condition(
    graph: &mut PlanGraph,
    pivot_columns: &[ExpressionId],
    value_expressions: &[ExpressionId],
    origin: Origin,
) -> PlanResult<ExpressionId> {
    if pivot_columns.is_empty() || pivot_columns.len() != value_expressions.len() {
        return Err(PlanError::InvalidArity { origin });
    }
    let condition = graph.add_expression(Expression::new(
        ExpressionKind::Binary {
            operator: BinaryOperator::IsNotDistinctFrom,
            left: pivot_columns[0],
            right: value_expressions[0],
        },
        origin,
    ))?;
    extend_pivot_match_condition(
        graph,
        condition,
        &pivot_columns[1..],
        &value_expressions[1..],
        origin,
    )
}

fn extend_pivot_match_condition(
    graph: &mut PlanGraph,
    mut condition: ExpressionId,
    pivot_columns: &[ExpressionId],
    value_expressions: &[ExpressionId],
    origin: Origin,
) -> PlanResult<ExpressionId> {
    for i in 0..pivot_columns.len() {
        condition = and_pivot_match_pair(
            graph,
            condition,
            pivot_columns[i],
            value_expressions[i],
            origin,
        )?;
    }
    Ok(condition)
}

fn and_pivot_match_pair(
    graph: &mut PlanGraph,
    condition: ExpressionId,
    left: ExpressionId,
    right: ExpressionId,
    origin: Origin,
) -> PlanResult<ExpressionId> {
    let next = graph.add_expression(Expression::new(
        ExpressionKind::Binary {
            operator: BinaryOperator::IsNotDistinctFrom,
            left,
            right,
        },
        origin,
    ))?;
    graph.add_expression(Expression::new(
        ExpressionKind::Binary {
            operator: BinaryOperator::And,
            left: condition,
            right: next,
        },
        origin,
    ))
}

fn apply_pivot_filter_to_agg(
    graph: &mut PlanGraph,
    agg_expr: ExpressionId,
    condition: ExpressionId,
    origin: Origin,
) -> PlanResult<ExpressionId> {
    let expr = graph.require_expression(agg_expr, origin)?.clone();
    match expr.kind {
        ExpressionKind::FunctionCall(mut call) => {
            call.site = graph.allocate_site_id()?;
            call.filter = Some(condition);
            if let Deferred::Pending(mut syntax) = call.function {
                syntax.filter = Some(condition);
                call.function = Deferred::Pending(syntax);
            }
            graph.add_expression(Expression::new(ExpressionKind::FunctionCall(call), origin))
        }
        ExpressionKind::Literal(_) => {
            let first_symbol = graph.intern_symbol("first")?;
            graph.add_system_call(
                first_symbol,
                vec![CallArgument {
                    name: None,
                    expression: agg_expr,
                }],
                false,
                None,
                Some(condition),
                Vec::new(),
                origin,
            )
        }
        _ => Ok(agg_expr),
    }
}

fn build_pivot_aggregate_items(
    graph: &mut PlanGraph,
    grouping: &[ExpressionId],
    pivot_aggregates: &[ExpressionId],
    pivot_aliases: &[Option<SymbolId>],
    origin: Origin,
) -> PlanResult<Vec<ExpressionId>> {
    let mut items = Vec::with_capacity(grouping.len() + pivot_aggregates.len());
    let mut i = 0usize;
    while i < grouping.len() {
        items.push(grouping[i]);
        i += 1;
    }
    let mut j = 0usize;
    while j < pivot_aggregates.len() {
        let alias = if j < pivot_aliases.len() {
            pivot_aliases[j]
        } else {
            None
        };
        let expr = maybe_wrap_pivot_alias(graph, pivot_aggregates[j], alias, origin)?;
        items.push(expr);
        j += 1;
    }
    Ok(items)
}

fn maybe_wrap_pivot_alias(
    graph: &mut PlanGraph,
    expr_id: ExpressionId,
    alias: Option<SymbolId>,
    origin: Origin,
) -> PlanResult<ExpressionId> {
    match alias {
        Some(name) => graph.add_expression(Expression::new(
            ExpressionKind::Alias(AliasSyntax {
                expression: expr_id,
                name,
                metadata: None,
            }),
            origin,
        )),
        None => Ok(expr_id),
    }
}

fn build_resolved_pivot_condition(
    graph: &mut PlanGraph,
    pivot_columns: &[ExpressionId],
    values: &[TypedValue],
    uses_pivot_first: bool,
    origin: Origin,
) -> PlanResult<ExpressionId> {
    if pivot_columns.is_empty() || pivot_columns.len() != values.len() {
        return Err(PlanError::InvalidArity { origin });
    }
    let initial = build_resolved_pivot_pair_pred(
        graph,
        pivot_columns[0],
        values[0],
        uses_pivot_first,
        origin,
    )?;
    extend_resolved_pivot_condition(
        graph,
        initial,
        &pivot_columns[1..],
        &values[1..],
        uses_pivot_first,
        origin,
    )
}

fn extend_resolved_pivot_condition(
    graph: &mut PlanGraph,
    mut condition: ExpressionId,
    pivot_columns: &[ExpressionId],
    values: &[TypedValue],
    uses_pivot_first: bool,
    origin: Origin,
) -> PlanResult<ExpressionId> {
    let mut j = 0usize;
    while j < pivot_columns.len() {
        let next = build_resolved_pivot_pair_pred(
            graph,
            pivot_columns[j],
            values[j],
            uses_pivot_first,
            origin,
        )?;
        condition = graph.add_expression(Expression::new(
            ExpressionKind::Binary {
                operator: BinaryOperator::And,
                left: condition,
                right: next,
            },
            origin,
        ))?;
        j += 1;
    }
    Ok(condition)
}

fn build_resolved_pivot_pair_pred(
    graph: &mut PlanGraph,
    column_expr: ExpressionId,
    typed_value: TypedValue,
    uses_pivot_first: bool,
    origin: Origin,
) -> PlanResult<ExpressionId> {
    if typed_value.value.is_none() {
        return graph.add_expression(Expression::new(
            ExpressionKind::Unary {
                operator: UnaryOperator::IsNull,
                expression: column_expr,
            },
            origin,
        ));
    }
    if is_typed_value_nan(graph, typed_value) {
        if uses_pivot_first {
            let bool_type = graph.add_data_type(DataType::Boolean)?;
            let false_value = graph.add_value(Value::Boolean(false))?;
            return graph.add_expression(Expression::new(
                ExpressionKind::Literal(TypedValue {
                    data_type: bool_type,
                    value: Some(false_value),
                }),
                origin,
            ));
        }
        let lit_expr = graph.add_expression(Expression::new(
            ExpressionKind::Literal(typed_value),
            origin,
        ))?;
        return graph.add_expression(Expression::new(
            ExpressionKind::Binary {
                operator: BinaryOperator::IsNotDistinctFrom,
                left: column_expr,
                right: lit_expr,
            },
            origin,
        ));
    }
    let lit_expr = graph.add_expression(Expression::new(
        ExpressionKind::Literal(typed_value),
        origin,
    ))?;
    graph.add_expression(Expression::new(
        ExpressionKind::Binary {
            operator: BinaryOperator::Equal,
            left: column_expr,
            right: lit_expr,
        },
        origin,
    ))
}

fn is_typed_value_nan(graph: &PlanGraph, typed_value: TypedValue) -> bool {
    let Some(value_id) = typed_value.value else {
        return false;
    };
    let Some(value) = graph.value(value_id) else {
        return false;
    };
    match *value {
        Value::Float32Bits(bits) => {
            (bits & 0x7f80_0000) == 0x7f80_0000 && (bits & 0x007f_ffff) != 0
        }
        Value::Float64Bits(bits) => {
            (bits & 0x7ff0_0000_0000_0000) == 0x7ff0_0000_0000_0000
                && (bits & 0x000f_ffff_ffff_ffff) != 0
        }
        Value::Float16Bits(bits) => {
            let exp = (bits >> 10) & 0x1f;
            let mant = bits & 0x03ff;
            exp == 0x1f && mant != 0
        }
        _ => false,
    }
}

fn build_pivot_row_present_expr(
    graph: &mut PlanGraph,
    condition: ExpressionId,
    origin: Origin,
) -> PlanResult<ExpressionId> {
    let int64_type = graph.add_data_type(DataType::Int64)?;
    let one_val = graph.add_value(Value::Int64(1))?;
    let zero_val = graph.add_value(Value::Int64(0))?;
    let one_expr = graph.add_expression(Expression::new(
        ExpressionKind::Literal(TypedValue {
            data_type: int64_type,
            value: Some(one_val),
        }),
        origin,
    ))?;
    let zero_expr = graph.add_expression(Expression::new(
        ExpressionKind::Literal(TypedValue {
            data_type: int64_type,
            value: Some(zero_val),
        }),
        origin,
    ))?;
    let count_symbol = graph.intern_symbol("count")?;
    let count_call = graph.add_system_call(
        count_symbol,
        vec![CallArgument {
            name: None,
            expression: one_expr,
        }],
        false,
        None,
        Some(condition),
        Vec::new(),
        origin,
    )?;
    graph.add_expression(Expression::new(
        ExpressionKind::Binary {
            operator: BinaryOperator::GreaterThan,
            left: count_call,
            right: zero_expr,
        },
        origin,
    ))
}

fn wrap_pivot_row_present(
    graph: &mut PlanGraph,
    filtered: ExpressionId,
    row_present: Option<ExpressionId>,
    origin: Origin,
) -> PlanResult<ExpressionId> {
    let Some(condition) = row_present else {
        return Ok(filtered);
    };
    let null_type = graph.add_data_type(DataType::Null)?;
    let null_expr = graph.add_expression(Expression::new(
        ExpressionKind::Literal(TypedValue {
            data_type: null_type,
            value: None,
        }),
        origin,
    ))?;
    graph.add_expression(Expression::new(
        ExpressionKind::Case(CaseExpression {
            operand: None,
            when_then: vec![(condition, filtered)],
            else_expression: Some(null_expr),
        }),
        origin,
    ))
}

fn resolve_pivot_agg_name_text(
    graph: &PlanGraph,
    aggregate_names: &[SymbolId],
    agg_idx: usize,
    origin: Origin,
) -> PlanResult<String> {
    if agg_idx < aggregate_names.len() {
        graph.require_symbol_owned(aggregate_names[agg_idx], origin)
    } else {
        let mut s = String::from("_c");
        push_usize_decimal(&mut s, agg_idx);
        Ok(s)
    }
}

fn format_resolved_pivot_col_name(
    graph: &mut PlanGraph,
    value_alias: SymbolId,
    aggregate_names: &[SymbolId],
    agg_idx: usize,
    single_aggregate: bool,
    origin: Origin,
) -> PlanResult<SymbolId> {
    if single_aggregate {
        return Ok(value_alias);
    }
    let mut combined = graph.require_symbol_owned(value_alias, origin)?;
    let agg_text = resolve_pivot_agg_name_text(graph, aggregate_names, agg_idx, origin)?;
    #[expect(clippy::single_char_add_str)]
    combined.push_str("_");
    combined.push_str(agg_text.as_str());
    graph.intern_symbol_owned(combined)
}

#[expect(
    clippy::single_char_add_str,
    clippy::needless_as_bytes,
    clippy::redundant_as_str
)]
fn format_pivot_value_name(
    graph: &mut PlanGraph,
    value_expressions: &[ExpressionId],
    agg_expr: ExpressionId,
    include_agg_suffix: bool,
    fallback_idx: usize,
    origin: Origin,
) -> PlanResult<SymbolId> {
    let mut out = String::new();
    for (i, &value_id) in value_expressions.iter().enumerate() {
        if i > 0 {
            out.push_str("_");
        }
        append_pivot_literal_text(graph, value_id, &mut out);
    }
    if out.as_str().as_bytes().is_empty() {
        return graph.intern_generated_column_name(fallback_idx);
    }
    if include_agg_suffix {
        let agg_name = derive_expression_name(graph, agg_expr, fallback_idx)?;
        let agg_text = String::from(graph.require_symbol(agg_name, origin)?);
        out.push_str("_");
        out.push_str(agg_text.as_str());
    }
    graph.intern_symbol(out.as_str())
}

fn append_pivot_literal_text(graph: &PlanGraph, expr_id: ExpressionId, out: &mut String) {
    let Some(expr) = graph.expression(expr_id) else {
        return;
    };
    let ExpressionKind::Literal(typed_value) = &expr.kind else {
        return;
    };
    let Some(value_id) = typed_value.value else {
        out.push_str("null");
        return;
    };
    let Some(value) = graph.value(value_id) else {
        return;
    };
    match value {
        Value::Utf8(symbol) => {
            if let Some(s) = graph.symbols().get(*symbol) {
                out.push_str(s);
            }
        }
        Value::Boolean(b) => out.push_str(if *b { "true" } else { "false" }),
        Value::Int8(n) => push_i64_decimal(out, *n as i64),
        Value::Int16(n) => push_i64_decimal(out, *n as i64),
        Value::Int32(n) => push_i64_decimal(out, *n as i64),
        Value::Int64(n) => push_i64_decimal(out, *n),
        Value::UInt8(n) => push_u64_decimal(out, *n as u64),
        Value::UInt16(n) => push_u64_decimal(out, *n as u64),
        Value::UInt32(n) => push_u64_decimal(out, *n as u64),
        Value::UInt64(n) => push_u64_decimal(out, *n),
        _ => {}
    }
}

fn is_first_or_last_call(graph: &PlanGraph, call: &FunctionCall) -> bool {
    let Deferred::Pending(syntax) = &call.function else {
        return false;
    };
    if syntax.name.len() != 1 {
        return false;
    }
    let Some(raw) = graph.symbols().get(syntax.name[0]) else {
        return false;
    };
    raw.eq_ignore_ascii_case("first")
        || raw.eq_ignore_ascii_case("first_value")
        || raw.eq_ignore_ascii_case("last")
        || raw.eq_ignore_ascii_case("last_value")
}

fn remap_pivot_call_args(
    arguments: &[CallArgument],
    mapped: &[Option<ExpressionId>],
    origin: Origin,
) -> PlanResult<Vec<CallArgument>> {
    let mut out = Vec::with_capacity(arguments.len());
    let mut i = 0usize;
    while i < arguments.len() {
        out.push(CallArgument {
            name: arguments[i].name,
            expression: require_mapped_expression(mapped, arguments[i].expression, origin)?,
        });
        i += 1;
    }
    Ok(out)
}

fn is_literal_expr(graph: &PlanGraph, expr_id: ExpressionId) -> bool {
    match graph.expression(expr_id) {
        Some(expr) => matches!(expr.kind, ExpressionKind::Literal(_)),
        None => false,
    }
}

fn inject_pivot_filter_expr(
    graph: &mut PlanGraph,
    agg_expr: ExpressionId,
    condition: ExpressionId,
    force_ignore_nulls: bool,
    origin: Origin,
) -> PlanResult<ExpressionId> {
    if is_literal_expr(graph, agg_expr) {
        let first_symbol = graph.intern_symbol("first")?;
        return graph.add_system_call(
            first_symbol,
            vec![CallArgument {
                name: None,
                expression: agg_expr,
            }],
            false,
            if force_ignore_nulls { Some(true) } else { None },
            Some(condition),
            Vec::new(),
            origin,
        );
    }
    let mut rewriter = PivotFilterRewriter {
        condition,
        force_ignore_nulls,
    };
    rewrite_expression(graph, agg_expr, false, &mut rewriter)
}

fn collect_pivot_referenced_columns(
    graph: &PlanGraph,
    pivot_columns: &[ExpressionId],
    aggregate_expressions: &[ExpressionId],
) -> Vec<SymbolId> {
    let mut used = Vec::new();
    let mut stack = Vec::with_capacity(pivot_columns.len() + aggregate_expressions.len());
    for &id in pivot_columns {
        stack.push(id);
    }
    for &id in aggregate_expressions {
        stack.push(id);
    }
    while let Some(id) = stack.pop() {
        let Some(expr) = graph.expression(id) else {
            continue;
        };
        match &expr.kind {
            ExpressionKind::Column(ColumnReference::Unresolved(unresolved)) => {
                used.push(unresolved.name);
            }
            ExpressionKind::Alias(alias) => {
                stack.push(alias.expression);
            }
            ExpressionKind::Cast(cast) => {
                stack.push(cast.expression);
            }
            ExpressionKind::GetStructField(field) => {
                stack.push(field.expression);
            }
            ExpressionKind::Unary { expression, .. } => {
                stack.push(*expression);
            }
            ExpressionKind::Binary { left, right, .. } => {
                stack.push(*left);
                stack.push(*right);
            }
            ExpressionKind::Case(case) => {
                if let Some(operand) = case.operand {
                    stack.push(operand);
                }
                for &(when_expr, then_expr) in &case.when_then {
                    stack.push(when_expr);
                    stack.push(then_expr);
                }
                if let Some(else_expr) = case.else_expression {
                    stack.push(else_expr);
                }
            }
            ExpressionKind::FunctionCall(call) => {
                for argument in &call.arguments {
                    stack.push(argument.expression);
                }
                if let Some(filter) = call.filter {
                    stack.push(filter);
                }
            }
            ExpressionKind::ExtractValue { child, extraction } => {
                stack.push(*child);
                stack.push(*extraction);
            }
            ExpressionKind::InList(in_list) => {
                stack.push(in_list.expression);
                for &item in &in_list.list {
                    stack.push(item);
                }
            }
            _ => {}
        }
    }
    used
}

fn infer_pivot_grouping_columns(
    graph: &mut PlanGraph,
    input_columns: &[ScopedColumn],
    used: &[SymbolId],
    case_sensitive: bool,
    origin: Origin,
) -> PlanResult<Vec<ExpressionId>> {
    let mut grouping = Vec::new();
    for (idx, column) in input_columns.iter().enumerate() {
        if !contains_symbol(graph, used, column.name, case_sensitive) {
            let expr = make_indexed_unresolved_col(graph, column.name, idx, origin)?;
            grouping.push(expr);
        }
    }
    Ok(grouping)
}

fn build_unpivot_projection(
    graph: &mut PlanGraph,
    spec: UnpivotProjectionSpec<'_>,
) -> PlanResult<(RelationId, ScopeInfo)> {
    let mut generated_column_names = Vec::with_capacity(1 + spec.value_column_names.len());
    generated_column_names.push(spec.variable_column_name);
    for &name in spec.value_column_names {
        generated_column_names.push(name);
    }
    let generate_relation = graph.add_relation_detached(Relation::new(
        RelationKind::Generate(Generate {
            input: spec.mapped_input,
            generator: spec.stack_call,
            outer: false,
            qualifier: None,
            column_names: generated_column_names.clone(),
        }),
        spec.origin,
    ))?;
    let after_filter = if !spec.include_nulls && !spec.value_column_names.is_empty() {
        let predicate = build_any_not_null_predicate(graph, spec.value_column_names, spec.origin)?;
        graph.add_relation_detached(Relation::new(
            RelationKind::Filter(Filter {
                input: generate_relation,
                predicate,
            }),
            spec.origin,
        ))?
    } else {
        generate_relation
    };
    let mut project_items = Vec::with_capacity(spec.ids.len() + generated_column_names.len());
    let mut output_names = Vec::with_capacity(spec.ids.len() + generated_column_names.len());
    append_unpivot_id_items(graph, spec.ids, &mut project_items, &mut output_names)?;
    append_unpivot_gen_items(
        graph,
        generated_column_names.as_slice(),
        spec.origin,
        &mut project_items,
        &mut output_names,
    )?;
    let rewritten = graph.add_relation_detached(Relation::new(
        RelationKind::Project(Project {
            input: after_filter,
            items: project_items,
        }),
        spec.origin,
    ))?;
    Ok((rewritten, ScopeInfo::from_names(output_names.as_slice())))
}

fn append_unpivot_id_items(
    graph: &mut PlanGraph,
    ids: &[ExpressionId],
    project_items: &mut Vec<SelectItem>,
    output_names: &mut Vec<SymbolId>,
) -> PlanResult<()> {
    for (i, &id_expr) in ids.iter().enumerate() {
        let name = derive_expression_name(graph, id_expr, i)?;
        project_items.push(SelectItem::Expression {
            expression: id_expr,
            alias: None,
            metadata: None,
        });
        output_names.push(name);
    }
    Ok(())
}

fn append_unpivot_gen_items(
    graph: &mut PlanGraph,
    generated_column_names: &[SymbolId],
    origin: Origin,
    project_items: &mut Vec<SelectItem>,
    output_names: &mut Vec<SymbolId>,
) -> PlanResult<()> {
    for &column_name in generated_column_names {
        let column_expr = make_unresolved_col(graph, column_name, origin)?;
        project_items.push(SelectItem::Expression {
            expression: column_expr,
            alias: Some(column_name),
            metadata: None,
        });
        output_names.push(column_name);
    }
    Ok(())
}
