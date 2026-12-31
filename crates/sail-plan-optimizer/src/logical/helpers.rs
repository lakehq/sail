// SPDX-License-Identifier: Apache-2.0

use alloc::vec::Vec;

use sail_plan_core::error::{PlanError, PlanResult};
use sail_plan_core::graph::{
    Aggregate, CaseExpression, CastExpression, Distinct, ExchangeRead, ExchangeWrite, Expression,
    ExpressionId, ExpressionKind, Filter, FunctionCall, Generate, GetStructField,
    GroupingSetExpression, InListExpression, Join, LambdaExpression, LateralJoin, LikeExpression,
    Limit, MonotonicId, Origin, PlanGraph, Project, Relation, RelationExtension, RelationId,
    RelationKind, Repartition, Sample, SchemaPivot, SeededRandom, SetOperation, Sort,
    SortOrderExpression, SparkPartitionId, Tail, UpdateFields, WindowExpression, WindowFrame,
    WindowFrameBoundary, WindowRelation, WindowSpec,
};
use sail_plan_core::rewrite::{
    remap_call_arguments, require_mapped_expression, require_mapped_relation,
};

/// Rebuilds a relation with all of its child `RelationId` inputs remapped through `mapped`.
pub(crate) fn remap_relation_children(
    graph: &mut PlanGraph,
    id: RelationId,
    relation: Relation,
    mapped: &[Option<RelationId>],
) -> PlanResult<RelationId> {
    let origin = relation.origin;
    let schema = relation.schema;
    let kind = match relation.kind {
        RelationKind::Scan(_)
        | RelationKind::Values(_)
        | RelationKind::Range(_)
        | RelationKind::LocalRelation(_)
        | RelationKind::Empty(_)
        | RelationKind::FragmentInput(_) => return Ok(id),
        RelationKind::Filter(filter) => RelationKind::Filter(Filter {
            input: require_mapped_relation(mapped, filter.input, origin)?,
            predicate: filter.predicate,
        }),
        RelationKind::Project(project) => RelationKind::Project(Project {
            input: require_mapped_relation(mapped, project.input, origin)?,
            items: project.items,
        }),
        RelationKind::Join(join) => RelationKind::Join(Join {
            left: require_mapped_relation(mapped, join.left, origin)?,
            right: require_mapped_relation(mapped, join.right, origin)?,
            kind: join.kind,
            condition: join.condition,
            join_data_type: join.join_data_type,
            strategy: join.strategy,
        }),
        RelationKind::Aggregate(agg) => RelationKind::Aggregate(Aggregate {
            input: require_mapped_relation(mapped, agg.input, origin)?,
            grouping: agg.grouping,
            aggregates: agg.aggregates,
            aggregate_aliases: agg.aggregate_aliases,
            having: agg.having,
            with_grouping_expressions: agg.with_grouping_expressions,
            mode: agg.mode,
            slot_mapping: None,
        }),
        RelationKind::Window(window) => RelationKind::Window(WindowRelation {
            input: require_mapped_relation(mapped, window.input, origin)?,
            items: window.items,
        }),
        RelationKind::Sort(sort) => RelationKind::Sort(Sort {
            input: require_mapped_relation(mapped, sort.input, origin)?,
            order: sort.order,
            is_global: sort.is_global,
            fetch: sort.fetch,
        }),
        RelationKind::Limit(limit) => RelationKind::Limit(Limit {
            input: require_mapped_relation(mapped, limit.input, origin)?,
            skip: limit.skip,
            fetch: limit.fetch,
            resolved_skip: limit.resolved_skip,
            resolved_fetch: limit.resolved_fetch,
        }),
        RelationKind::Distinct(distinct) => RelationKind::Distinct(Distinct {
            input: require_mapped_relation(mapped, distinct.input, origin)?,
            on_expressions: distinct.on_expressions,
        }),
        RelationKind::SetOperation(op) => RelationKind::SetOperation(SetOperation {
            left: require_mapped_relation(mapped, op.left, origin)?,
            right: require_mapped_relation(mapped, op.right, origin)?,
            kind: op.kind,
            is_all: op.is_all,
            by_name: op.by_name,
            allow_missing_columns: op.allow_missing_columns,
        }),
        RelationKind::Generate(generate) => RelationKind::Generate(Generate {
            input: require_mapped_relation(mapped, generate.input, origin)?,
            generator: generate.generator,
            outer: generate.outer,
            qualifier: generate.qualifier,
            column_names: generate.column_names,
        }),
        RelationKind::LateralJoin(join) => RelationKind::LateralJoin(LateralJoin {
            left: require_mapped_relation(mapped, join.left, origin)?,
            right: require_mapped_relation(mapped, join.right, origin)?,
            kind: join.kind,
            condition: join.condition,
        }),
        RelationKind::Repartition(rep) => RelationKind::Repartition(Repartition {
            input: require_mapped_relation(mapped, rep.input, origin)?,
            kind: rep.kind,
            num_partitions: rep.num_partitions,
        }),
        RelationKind::Sample(sample) => RelationKind::Sample(Sample {
            input: require_mapped_relation(mapped, sample.input, origin)?,
            lower_bound_bits: sample.lower_bound_bits,
            upper_bound_bits: sample.upper_bound_bits,
            with_replacement: sample.with_replacement,
            seed: sample.seed,
            deterministic_order: sample.deterministic_order,
        }),
        RelationKind::Tail(tail) => RelationKind::Tail(Tail {
            input: require_mapped_relation(mapped, tail.input, origin)?,
            limit: tail.limit,
            resolved_limit: tail.resolved_limit,
        }),
        RelationKind::MonotonicId(node) => RelationKind::MonotonicId(MonotonicId {
            input: require_mapped_relation(mapped, node.input, origin)?,
            column_name: node.column_name,
        }),
        RelationKind::SparkPartitionId(node) => RelationKind::SparkPartitionId(SparkPartitionId {
            input: require_mapped_relation(mapped, node.input, origin)?,
            column_name: node.column_name,
        }),
        RelationKind::SeededRandom(node) => RelationKind::SeededRandom(SeededRandom {
            input: require_mapped_relation(mapped, node.input, origin)?,
            column_name: node.column_name,
            seed: node.seed,
        }),
        RelationKind::SchemaPivot(node) => RelationKind::SchemaPivot(SchemaPivot {
            input: require_mapped_relation(mapped, node.input, origin)?,
            names: node.names,
            values: node.values,
        }),
        RelationKind::Extension(ext) => RelationKind::Extension(RelationExtension {
            site: ext.site,
            kind: ext.kind,
            payload_id: ext.payload_id,
            inputs: remap_relation_list(ext.inputs.as_slice(), mapped, origin)?,
            effect: ext.effect,
        }),
        RelationKind::ExchangeWrite(write) => RelationKind::ExchangeWrite(ExchangeWrite {
            input: require_mapped_relation(mapped, write.input, origin)?,
            distribution: write.distribution,
            mode: write.mode,
            placement: write.placement,
        }),
        RelationKind::ExchangeRead(read) => RelationKind::ExchangeRead(ExchangeRead {
            producer: require_mapped_relation(mapped, read.producer, origin)?,
            mode: read.mode,
        }),
        RelationKind::SubqueryAlias(_)
        | RelationKind::WithCtes(_)
        | RelationKind::WithRelations(_)
        | RelationKind::WithParameters(_)
        | RelationKind::NamedWindows(_)
        | RelationKind::PlanIdScope(_)
        | RelationKind::Hint(_)
        | RelationKind::SurfaceOp(_) => {
            return Err(PlanError::ConstraintViolation { origin });
        }
    };
    graph.add_relation_detached(Relation {
        kind,
        schema,
        origin,
    })
}

pub(crate) fn remap_relation_list(
    ids: &[RelationId],
    mapped: &[Option<RelationId>],
    origin: Origin,
) -> PlanResult<Vec<RelationId>> {
    let mut out = Vec::with_capacity(ids.len());
    for &id in ids {
        out.push(require_mapped_relation(mapped, id, origin)?);
    }
    Ok(out)
}

/// Rebuilds an analyzed `ExpressionKind` with all child `ExpressionId`s remapped through `mapped`.
pub(crate) fn rebuild_analyzed_expression_kind(
    kind: ExpressionKind,
    mapped: &[Option<ExpressionId>],
    origin: Origin,
) -> PlanResult<ExpressionKind> {
    match kind {
        ExpressionKind::Literal(tv) => Ok(ExpressionKind::Literal(tv)),
        ExpressionKind::Column(c) => Ok(ExpressionKind::Column(c)),
        ExpressionKind::OuterReference { attribute } => {
            Ok(ExpressionKind::OuterReference { attribute })
        }
        ExpressionKind::Unary {
            operator,
            expression: child,
        } => Ok(ExpressionKind::Unary {
            operator,
            expression: require_mapped_expression(mapped, child, origin)?,
        }),
        ExpressionKind::Binary {
            operator,
            left,
            right,
        } => Ok(ExpressionKind::Binary {
            operator,
            left: require_mapped_expression(mapped, left, origin)?,
            right: require_mapped_expression(mapped, right, origin)?,
        }),
        ExpressionKind::Cast(cast) => Ok(ExpressionKind::Cast(CastExpression {
            expression: require_mapped_expression(mapped, cast.expression, origin)?,
            target_type: cast.target_type,
            naming: cast.naming,
            is_try: cast.is_try,
        })),
        ExpressionKind::Case(case) => Ok(ExpressionKind::Case(CaseExpression {
            operand: remap_opt_expr(case.operand, mapped, origin)?,
            when_then: remap_case_branches(case.when_then.as_slice(), mapped, origin)?,
            else_expression: remap_opt_expr(case.else_expression, mapped, origin)?,
        })),
        ExpressionKind::InList(in_list) => Ok(ExpressionKind::InList(InListExpression {
            expression: require_mapped_expression(mapped, in_list.expression, origin)?,
            list: remap_expr_list(in_list.list.as_slice(), mapped, origin)?,
            negated: in_list.negated,
        })),
        ExpressionKind::Like(like) => Ok(ExpressionKind::Like(LikeExpression {
            expression: require_mapped_expression(mapped, like.expression, origin)?,
            pattern: require_mapped_expression(mapped, like.pattern, origin)?,
            negated: like.negated,
            escape_char: like.escape_char,
            case_insensitive: like.case_insensitive,
            is_similar_to: like.is_similar_to,
        })),
        ExpressionKind::GetStructField(get) => Ok(ExpressionKind::GetStructField(GetStructField {
            expression: require_mapped_expression(mapped, get.expression, origin)?,
            field_index: get.field_index,
            field_name: get.field_name,
        })),
        ExpressionKind::ExtractValue { child, extraction } => Ok(ExpressionKind::ExtractValue {
            child: require_mapped_expression(mapped, child, origin)?,
            extraction: require_mapped_expression(mapped, extraction, origin)?,
        }),
        ExpressionKind::UpdateFields(update) => Ok(ExpressionKind::UpdateFields(UpdateFields {
            struct_expression: require_mapped_expression(mapped, update.struct_expression, origin)?,
            field_path: update.field_path,
            value_expression: remap_opt_expr(update.value_expression, mapped, origin)?,
        })),
        ExpressionKind::FunctionCall(call) => Ok(ExpressionKind::FunctionCall(FunctionCall {
            site: call.site,
            function: call.function,
            arguments: remap_call_arguments(call.arguments.as_slice(), mapped, origin)?,
            argument_constants: call.argument_constants,
            is_distinct: call.is_distinct,
            ignore_nulls: call.ignore_nulls,
            filter: remap_opt_expr(call.filter, mapped, origin)?,
            order_by: remap_sort_orders(call.order_by.as_slice(), mapped, origin)?,
        })),
        ExpressionKind::Window(window) => {
            let spec = match window.spec {
                WindowSpec::Named(sym) => WindowSpec::Named(sym),
                WindowSpec::Inline {
                    cluster_by,
                    partition_by,
                    order_by,
                    frame,
                } => WindowSpec::Inline {
                    cluster_by: remap_expr_list(cluster_by.as_slice(), mapped, origin)?,
                    partition_by: remap_expr_list(partition_by.as_slice(), mapped, origin)?,
                    order_by: remap_sort_orders(order_by.as_slice(), mapped, origin)?,
                    frame: remap_window_frame(frame, mapped, origin)?,
                },
            };
            Ok(ExpressionKind::Window(WindowExpression {
                function: require_mapped_expression(mapped, window.function, origin)?,
                spec,
            }))
        }
        ExpressionKind::Lambda(lambda) => Ok(ExpressionKind::Lambda(LambdaExpression {
            parameters: lambda.parameters,
            body: require_mapped_expression(mapped, lambda.body, origin)?,
        })),
        ExpressionKind::LambdaVariable { name, id } => {
            Ok(ExpressionKind::LambdaVariable { name, id })
        }
        ExpressionKind::GroupingSet(grouping) => {
            let g = match grouping {
                GroupingSetExpression::Rollup(items) => GroupingSetExpression::Rollup(
                    remap_expr_list(items.as_slice(), mapped, origin)?,
                ),
                GroupingSetExpression::Cube(items) => {
                    GroupingSetExpression::Cube(remap_expr_list(items.as_slice(), mapped, origin)?)
                }
                GroupingSetExpression::GroupingSets(sets) => GroupingSetExpression::GroupingSets(
                    remap_grouping_sets(sets.as_slice(), mapped, origin)?,
                ),
            };
            Ok(ExpressionKind::GroupingSet(g))
        }
        ExpressionKind::ScalarSubquery { subquery } => {
            Ok(ExpressionKind::ScalarSubquery { subquery })
        }
        ExpressionKind::Exists { subquery, negated } => {
            Ok(ExpressionKind::Exists { subquery, negated })
        }
        ExpressionKind::InSubquery {
            expression: child,
            subquery,
            negated,
        } => Ok(ExpressionKind::InSubquery {
            expression: require_mapped_expression(mapped, child, origin)?,
            subquery,
            negated,
        }),
        ExpressionKind::TableArgument { relation } => {
            Ok(ExpressionKind::TableArgument { relation })
        }
        ExpressionKind::DefaultColumnValue => Ok(ExpressionKind::DefaultColumnValue),
        ExpressionKind::Wildcard { qualifier } => Ok(ExpressionKind::Wildcard { qualifier }),
        ExpressionKind::ArgumentSlot(_)
        | ExpressionKind::Alias(_)
        | ExpressionKind::MultiAlias(_)
        | ExpressionKind::Between(_)
        | ExpressionKind::SubqueryRef { .. }
        | ExpressionKind::UnresolvedRegex { .. }
        | ExpressionKind::Placeholder { .. }
        | ExpressionKind::IdentifierClause { .. }
        | ExpressionKind::UnresolvedTemporal { .. }
        | ExpressionKind::SortOrder(_) => Err(PlanError::ConstraintViolation { origin }),
    }
}

pub(crate) fn rebuild_analyzed_expression(
    graph: &mut PlanGraph,
    expression: Expression,
    mapped: &[Option<ExpressionId>],
) -> PlanResult<ExpressionId> {
    let origin = expression.origin;
    let kind = rebuild_analyzed_expression_kind(expression.kind, mapped, origin)?;
    graph.add_expression(Expression {
        kind,
        field: expression.field,
        properties: expression.properties,
        origin,
    })
}

pub(crate) fn remap_expr_list(
    exprs: &[ExpressionId],
    mapped: &[Option<ExpressionId>],
    origin: Origin,
) -> PlanResult<Vec<ExpressionId>> {
    let mut out = Vec::with_capacity(exprs.len());
    for &id in exprs {
        out.push(require_mapped_expression(mapped, id, origin)?);
    }
    Ok(out)
}

pub(crate) fn remap_opt_expr(
    expr: Option<ExpressionId>,
    mapped: &[Option<ExpressionId>],
    origin: Origin,
) -> PlanResult<Option<ExpressionId>> {
    match expr {
        Some(id) => Ok(Some(require_mapped_expression(mapped, id, origin)?)),
        None => Ok(None),
    }
}

pub(crate) fn remap_case_branches(
    branches: &[(ExpressionId, ExpressionId)],
    mapped: &[Option<ExpressionId>],
    origin: Origin,
) -> PlanResult<Vec<(ExpressionId, ExpressionId)>> {
    let mut out = Vec::with_capacity(branches.len());
    for &(w, t) in branches {
        out.push((
            require_mapped_expression(mapped, w, origin)?,
            require_mapped_expression(mapped, t, origin)?,
        ));
    }
    Ok(out)
}

pub(crate) fn remap_sort_orders(
    orders: &[SortOrderExpression],
    mapped: &[Option<ExpressionId>],
    origin: Origin,
) -> PlanResult<Vec<SortOrderExpression>> {
    let mut out = Vec::with_capacity(orders.len());
    for order in orders {
        out.push(SortOrderExpression {
            expression: require_mapped_expression(mapped, order.expression, origin)?,
            ascending: order.ascending,
            nulls_first: order.nulls_first,
            explicit_direction: order.explicit_direction,
            explicit_nulls: order.explicit_nulls,
        });
    }
    Ok(out)
}

pub(crate) fn remap_window_frame(
    frame: Option<WindowFrame>,
    mapped: &[Option<ExpressionId>],
    origin: Origin,
) -> PlanResult<Option<WindowFrame>> {
    match frame {
        Some(f) => Ok(Some(WindowFrame {
            kind: f.kind,
            lower: remap_window_boundary(f.lower, mapped, origin)?,
            upper: remap_window_boundary(f.upper, mapped, origin)?,
        })),
        None => Ok(None),
    }
}

fn remap_window_boundary(
    boundary: WindowFrameBoundary,
    mapped: &[Option<ExpressionId>],
    origin: Origin,
) -> PlanResult<WindowFrameBoundary> {
    match boundary {
        WindowFrameBoundary::Preceding(id) => Ok(WindowFrameBoundary::Preceding(
            require_mapped_expression(mapped, id, origin)?,
        )),
        WindowFrameBoundary::Following(id) => Ok(WindowFrameBoundary::Following(
            require_mapped_expression(mapped, id, origin)?,
        )),
        WindowFrameBoundary::Value(id) => Ok(WindowFrameBoundary::Value(
            require_mapped_expression(mapped, id, origin)?,
        )),
        other => Ok(other),
    }
}

fn remap_grouping_sets(
    sets: &[Vec<ExpressionId>],
    mapped: &[Option<ExpressionId>],
    origin: Origin,
) -> PlanResult<Vec<Vec<ExpressionId>>> {
    let mut out = Vec::with_capacity(sets.len());
    for set in sets {
        out.push(remap_expr_list(set.as_slice(), mapped, origin)?);
    }
    Ok(out)
}
