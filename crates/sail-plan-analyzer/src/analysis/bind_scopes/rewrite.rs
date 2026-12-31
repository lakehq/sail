// SPDX-License-Identifier: Apache-2.0

use alloc::vec::Vec;

use sail_plan_core::error::{PlanError, PlanResult};
use sail_plan_core::graph::{
    Aggregate, CallArgument, Deferred, Distinct, Expression, ExpressionId, ExpressionKind, Filter,
    Generate, Hint, Join, JoinCondition, JoinCriteriaSyntax, JoinKeyPair, LateralJoin, Limit,
    MonotonicId, Origin, PivotSyntax, PivotValueSyntax, PlanGraph, PlanIdScope, Project, Relation,
    RelationExtension, RelationId, RelationKind, Repartition, RepartitionKind, Sample, Scan,
    SchemaPivot, SeededRandom, SelectItem, SetOperation, SnapshotSelector, Sort,
    SortOrderExpression, SourceSyntax, SparkPartitionId, SubqueryAlias, SubqueryRefKind,
    SurfaceRelationOp, TableSampleMethod, Tail, UnpivotSyntax, UnpivotValueSyntax, Values,
    WildcardOptions, WildcardReplaceColumn, WindowExpression, WindowFrame, WindowFrameBoundary,
    WindowItem, WindowRelation, WindowSpec,
};
use sail_plan_core::rewrite::{ExpressionRewriter, require_mapped_expression, rewrite_expression};

use crate::analysis::bind_scopes::helpers::{
    clone_relation_with_fresh_sites, find_mapped_relation, find_mapped_relations,
    resolve_placeholder_param,
};
use crate::analysis::bind_scopes::worklist::LexicalScope;
use crate::analysis::helpers::{
    rebuild_expression_with_mapped_children, remap_mapped_exprs, remap_mapped_sort_orders,
    remap_mapped_window_frame,
};

pub(crate) fn rebuild_relation_with_bound_scope(
    graph: &mut PlanGraph,
    id: RelationId,
    direct_map: &[(RelationId, RelationId)],
    sub_map: &[(RelationId, RelationId)],
    scope: &LexicalScope,
) -> PlanResult<RelationId> {
    let relation = graph.require_relation(id, Origin::none())?.clone();
    let origin = relation.origin;
    let schema = relation.schema;

    match relation.kind {
        RelationKind::Scan(scan) => {
            let source = match scan.source {
                Deferred::Ready(s) => Deferred::Ready(s),
                Deferred::Pending(syntax) => {
                    Deferred::Pending(bind_source_syntax(graph, syntax, scope, sub_map)?)
                }
            };
            let snapshot = match scan.snapshot {
                Deferred::Ready(s) => Deferred::Ready(s),
                Deferred::Pending(sel) => {
                    Deferred::Pending(bind_snapshot_selector(graph, sel, scope, sub_map)?)
                }
            };
            graph.add_relation_detached(Relation {
                kind: RelationKind::Scan(Scan {
                    site: scan.site,
                    source,
                    snapshot,
                    read: scan.read,
                }),
                schema,
                origin,
            })
        }
        RelationKind::Project(project) => {
            let input = find_mapped_relation(direct_map, project.input);
            let items = bind_select_items(graph, project.items.as_slice(), scope, sub_map)?;
            graph.add_relation_detached(Relation {
                kind: RelationKind::Project(Project { input, items }),
                schema,
                origin,
            })
        }
        RelationKind::Filter(filter) => {
            let input = find_mapped_relation(direct_map, filter.input);
            let predicate = bind_expression(graph, filter.predicate, scope, sub_map)?;
            graph.add_relation_detached(Relation {
                kind: RelationKind::Filter(Filter { input, predicate }),
                schema,
                origin,
            })
        }
        RelationKind::Join(join) => {
            let left = find_mapped_relation(direct_map, join.left);
            let right = find_mapped_relation(direct_map, join.right);
            let condition = match join.condition {
                Deferred::Pending(JoinCriteriaSyntax::On(expr)) => Deferred::Pending(
                    JoinCriteriaSyntax::On(bind_expression(graph, expr, scope, sub_map)?),
                ),
                Deferred::Pending(other) => Deferred::Pending(other),
                Deferred::Ready(cond) => Deferred::Ready(JoinCondition {
                    equi_keys: bind_join_keys(graph, cond.equi_keys.as_slice(), scope, sub_map)?,
                    filter: bind_opt_expr(graph, cond.filter, scope, sub_map)?,
                    null_aware: cond.null_aware,
                }),
            };
            graph.add_relation_detached(Relation {
                kind: RelationKind::Join(Join {
                    left,
                    right,
                    kind: join.kind,
                    condition,
                    join_data_type: join.join_data_type,
                    strategy: join.strategy,
                }),
                schema,
                origin,
            })
        }
        RelationKind::Aggregate(agg) => {
            let input = find_mapped_relation(direct_map, agg.input);
            let grouping = bind_expr_list(graph, agg.grouping.as_slice(), scope, sub_map)?;
            let aggregates = bind_expr_list(graph, agg.aggregates.as_slice(), scope, sub_map)?;
            let having = bind_opt_expr(graph, agg.having, scope, sub_map)?;
            graph.add_relation_detached(Relation {
                kind: RelationKind::Aggregate(Aggregate {
                    input,
                    grouping,
                    aggregates,
                    aggregate_aliases: agg.aggregate_aliases,
                    having,
                    with_grouping_expressions: agg.with_grouping_expressions,
                    mode: agg.mode,
                    slot_mapping: None,
                }),
                schema,
                origin,
            })
        }
        RelationKind::Window(window) => {
            let input = find_mapped_relation(direct_map, window.input);
            let items = bind_window_items(graph, window.items.as_slice(), scope, sub_map)?;
            graph.add_relation_detached(Relation {
                kind: RelationKind::Window(WindowRelation { input, items }),
                schema,
                origin,
            })
        }
        RelationKind::Sort(sort) => {
            let input = find_mapped_relation(direct_map, sort.input);
            let order = bind_sort_orders(graph, sort.order.as_slice(), scope, sub_map)?;
            graph.add_relation_detached(Relation {
                kind: RelationKind::Sort(Sort {
                    input,
                    order,
                    is_global: sort.is_global,
                    fetch: sort.fetch,
                }),
                schema,
                origin,
            })
        }
        RelationKind::Limit(limit) => {
            let input = find_mapped_relation(direct_map, limit.input);
            let skip = bind_opt_expr(graph, limit.skip, scope, sub_map)?;
            let fetch = bind_opt_expr(graph, limit.fetch, scope, sub_map)?;
            graph.add_relation_detached(Relation {
                kind: RelationKind::Limit(Limit {
                    input,
                    skip,
                    fetch,
                    resolved_skip: limit.resolved_skip,
                    resolved_fetch: limit.resolved_fetch,
                }),
                schema,
                origin,
            })
        }
        RelationKind::Distinct(distinct) => {
            let input = find_mapped_relation(direct_map, distinct.input);
            let on_expressions = match distinct.on_expressions {
                Some(exprs) => Some(bind_expr_list(graph, exprs.as_slice(), scope, sub_map)?),
                None => None,
            };
            graph.add_relation_detached(Relation {
                kind: RelationKind::Distinct(Distinct {
                    input,
                    on_expressions,
                }),
                schema,
                origin,
            })
        }
        RelationKind::SetOperation(op) => {
            let left = find_mapped_relation(direct_map, op.left);
            let right = find_mapped_relation(direct_map, op.right);
            graph.add_relation_detached(Relation {
                kind: RelationKind::SetOperation(SetOperation {
                    left,
                    right,
                    kind: op.kind,
                    is_all: op.is_all,
                    by_name: op.by_name,
                    allow_missing_columns: op.allow_missing_columns,
                }),
                schema,
                origin,
            })
        }
        RelationKind::Values(values) => {
            let rows = bind_value_rows(graph, values.rows.as_slice(), scope, sub_map)?;
            graph.add_relation_detached(Relation {
                kind: RelationKind::Values(Values { rows }),
                schema,
                origin,
            })
        }
        RelationKind::Range(_)
        | RelationKind::LocalRelation(_)
        | RelationKind::Empty(_)
        | RelationKind::FragmentInput(_) => Ok(id),
        RelationKind::Generate(generate) => {
            let input = find_mapped_relation(direct_map, generate.input);
            let generator = bind_expression(graph, generate.generator, scope, sub_map)?;
            graph.add_relation_detached(Relation {
                kind: RelationKind::Generate(Generate {
                    input,
                    generator,
                    outer: generate.outer,
                    qualifier: generate.qualifier,
                    column_names: generate.column_names,
                }),
                schema,
                origin,
            })
        }
        RelationKind::LateralJoin(join) => {
            let left = find_mapped_relation(direct_map, join.left);
            let right = find_mapped_relation(direct_map, join.right);
            let condition = bind_opt_expr(graph, join.condition, scope, sub_map)?;
            graph.add_relation_detached(Relation {
                kind: RelationKind::LateralJoin(LateralJoin {
                    left,
                    right,
                    kind: join.kind,
                    condition,
                }),
                schema,
                origin,
            })
        }
        RelationKind::Repartition(rep) => {
            let input = find_mapped_relation(direct_map, rep.input);
            let kind = match rep.kind {
                RepartitionKind::RoundRobin => RepartitionKind::RoundRobin,
                RepartitionKind::Coalesce => RepartitionKind::Coalesce,
                RepartitionKind::Hash(exprs) => {
                    RepartitionKind::Hash(bind_expr_list(graph, exprs.as_slice(), scope, sub_map)?)
                }
            };
            graph.add_relation_detached(Relation {
                kind: RelationKind::Repartition(Repartition {
                    input,
                    kind,
                    num_partitions: rep.num_partitions,
                }),
                schema,
                origin,
            })
        }
        RelationKind::Sample(sample) => {
            let input = find_mapped_relation(direct_map, sample.input);
            graph.add_relation_detached(Relation {
                kind: RelationKind::Sample(Sample {
                    input,
                    lower_bound_bits: sample.lower_bound_bits,
                    upper_bound_bits: sample.upper_bound_bits,
                    with_replacement: sample.with_replacement,
                    seed: sample.seed,
                    deterministic_order: sample.deterministic_order,
                }),
                schema,
                origin,
            })
        }
        RelationKind::Tail(tail) => {
            let input = find_mapped_relation(direct_map, tail.input);
            let limit = bind_expression(graph, tail.limit, scope, sub_map)?;
            graph.add_relation_detached(Relation {
                kind: RelationKind::Tail(Tail {
                    input,
                    limit,
                    resolved_limit: tail.resolved_limit,
                }),
                schema,
                origin,
            })
        }
        RelationKind::MonotonicId(node) => {
            let input = find_mapped_relation(direct_map, node.input);
            graph.add_relation_detached(Relation {
                kind: RelationKind::MonotonicId(MonotonicId {
                    input,
                    column_name: node.column_name,
                }),
                schema,
                origin,
            })
        }
        RelationKind::SparkPartitionId(node) => {
            let input = find_mapped_relation(direct_map, node.input);
            graph.add_relation_detached(Relation {
                kind: RelationKind::SparkPartitionId(SparkPartitionId {
                    input,
                    column_name: node.column_name,
                }),
                schema,
                origin,
            })
        }
        RelationKind::SeededRandom(node) => {
            let input = find_mapped_relation(direct_map, node.input);
            graph.add_relation_detached(Relation {
                kind: RelationKind::SeededRandom(SeededRandom {
                    input,
                    column_name: node.column_name,
                    seed: node.seed,
                }),
                schema,
                origin,
            })
        }
        RelationKind::SchemaPivot(node) => {
            let input = find_mapped_relation(direct_map, node.input);
            graph.add_relation_detached(Relation {
                kind: RelationKind::SchemaPivot(SchemaPivot {
                    input,
                    names: node.names,
                    values: node.values,
                }),
                schema,
                origin,
            })
        }
        RelationKind::Extension(ext) => {
            let inputs = find_mapped_relations(direct_map, ext.inputs.as_slice());
            graph.add_relation_detached(Relation {
                kind: RelationKind::Extension(RelationExtension {
                    site: ext.site,
                    kind: ext.kind,
                    payload_id: ext.payload_id,
                    inputs,
                    effect: ext.effect,
                }),
                schema,
                origin,
            })
        }
        RelationKind::SubqueryAlias(alias) => {
            let input = find_mapped_relation(direct_map, alias.input);
            graph.add_relation_detached(Relation {
                kind: RelationKind::SubqueryAlias(SubqueryAlias {
                    input,
                    alias: alias.alias,
                    qualifier: alias.qualifier,
                    columns: alias.columns,
                }),
                schema,
                origin,
            })
        }
        RelationKind::PlanIdScope(plan_scope) => {
            let input = find_mapped_relation(direct_map, plan_scope.input);
            graph.add_relation_detached(Relation {
                kind: RelationKind::PlanIdScope(PlanIdScope {
                    input,
                    plan_id: plan_scope.plan_id,
                }),
                schema,
                origin,
            })
        }
        RelationKind::Hint(hint) => {
            let input = find_mapped_relation(direct_map, hint.input);
            let parameters = bind_expr_list(graph, hint.parameters.as_slice(), scope, sub_map)?;
            graph.add_relation_detached(Relation {
                kind: RelationKind::Hint(Hint {
                    input,
                    name: hint.name,
                    parameters,
                }),
                schema,
                origin,
            })
        }
        RelationKind::SurfaceOp(op) => {
            let op = bind_surface_op(graph, op, direct_map, sub_map, scope)?;
            graph.add_relation_detached(Relation {
                kind: RelationKind::SurfaceOp(op),
                schema,
                origin,
            })
        }
        RelationKind::WithCtes(_)
        | RelationKind::WithRelations(_)
        | RelationKind::WithParameters(_)
        | RelationKind::NamedWindows(_)
        | RelationKind::ExchangeWrite(_)
        | RelationKind::ExchangeRead(_) => Err(PlanError::ConstraintViolation { origin }),
    }
}

pub(crate) fn bind_window_spec(
    graph: &mut PlanGraph,
    spec: &WindowSpec,
    scope: &LexicalScope,
    sub_map: &[(RelationId, RelationId)],
    origin: Origin,
) -> PlanResult<WindowSpec> {
    match spec {
        WindowSpec::Named(name) => scope
            .find_named_window(graph, *name)
            .ok_or(PlanError::UnsupportedSyntax { origin }),
        WindowSpec::Inline {
            cluster_by,
            partition_by,
            order_by,
            frame,
        } => {
            let cluster_by = bind_expr_list(graph, cluster_by.as_slice(), scope, sub_map)?;
            let partition_by = bind_expr_list(graph, partition_by.as_slice(), scope, sub_map)?;
            let order_by = bind_sort_orders(graph, order_by.as_slice(), scope, sub_map)?;
            let frame = match frame {
                Some(f) => Some(WindowFrame {
                    kind: f.kind,
                    lower: bind_window_boundary(graph, &f.lower, scope, sub_map)?,
                    upper: bind_window_boundary(graph, &f.upper, scope, sub_map)?,
                }),
                None => None,
            };
            Ok(WindowSpec::Inline {
                cluster_by,
                partition_by,
                order_by,
                frame,
            })
        }
    }
}

fn bind_surface_op(
    graph: &mut PlanGraph,
    op: SurfaceRelationOp,
    direct_map: &[(RelationId, RelationId)],
    sub_map: &[(RelationId, RelationId)],
    scope: &LexicalScope,
) -> PlanResult<SurfaceRelationOp> {
    match op {
        SurfaceRelationOp::ToDf {
            input,
            column_names,
        } => Ok(SurfaceRelationOp::ToDf {
            input: find_mapped_relation(direct_map, input),
            column_names,
        }),
        SurfaceRelationOp::WithColumnsRenamed { input, renames } => {
            Ok(SurfaceRelationOp::WithColumnsRenamed {
                input: find_mapped_relation(direct_map, input),
                renames,
            })
        }
        SurfaceRelationOp::Drop {
            input,
            columns,
            column_names,
        } => Ok(SurfaceRelationOp::Drop {
            input: find_mapped_relation(direct_map, input),
            columns: bind_expr_list(graph, columns.as_slice(), scope, sub_map)?,
            column_names,
        }),
        SurfaceRelationOp::WithColumns { input, aliases } => Ok(SurfaceRelationOp::WithColumns {
            input: find_mapped_relation(direct_map, input),
            aliases: bind_expr_list(graph, aliases.as_slice(), scope, sub_map)?,
        }),
        SurfaceRelationOp::ToSchema {
            input,
            target_schema,
        } => Ok(SurfaceRelationOp::ToSchema {
            input: find_mapped_relation(direct_map, input),
            target_schema,
        }),
        SurfaceRelationOp::Pivot(pivot) => Ok(SurfaceRelationOp::Pivot(PivotSyntax {
            site: pivot.site,
            input: find_mapped_relation(direct_map, pivot.input),
            grouping: match pivot.grouping {
                Some(g) => Some(bind_expr_list(graph, g.as_slice(), scope, sub_map)?),
                None => None,
            },
            aggregate: bind_expr_list(graph, pivot.aggregate.as_slice(), scope, sub_map)?,
            columns: bind_expr_list(graph, pivot.columns.as_slice(), scope, sub_map)?,
            values: bind_pivot_values(graph, pivot.values.as_slice(), scope, sub_map)?,
            resolved: pivot.resolved,
        })),
        SurfaceRelationOp::Unpivot(unpivot) => Ok(SurfaceRelationOp::Unpivot(UnpivotSyntax {
            input: find_mapped_relation(direct_map, unpivot.input),
            ids: match unpivot.ids {
                Some(ids) => Some(bind_expr_list(graph, ids.as_slice(), scope, sub_map)?),
                None => None,
            },
            values: match unpivot.values {
                Some(v) => Some(bind_unpivot_values(graph, v.as_slice(), scope, sub_map)?),
                None => None,
            },
            variable_column_name: unpivot.variable_column_name,
            value_column_names: unpivot.value_column_names,
            include_nulls: unpivot.include_nulls,
        })),
        SurfaceRelationOp::TableSample {
            input,
            method,
            seed,
        } => {
            let input = find_mapped_relation(direct_map, input);
            let method = match method {
                TableSampleMethod::Percent(expr) => {
                    TableSampleMethod::Percent(bind_expression(graph, expr, scope, sub_map)?)
                }
                TableSampleMethod::Rows(expr) => {
                    TableSampleMethod::Rows(bind_expression(graph, expr, scope, sub_map)?)
                }
                other => other,
            };
            Ok(SurfaceRelationOp::TableSample {
                input,
                method,
                seed,
            })
        }
        SurfaceRelationOp::LateralView {
            input,
            function,
            arguments,
            table_alias,
            column_aliases,
            outer,
        } => {
            #[expect(
                clippy::manual_map,
                reason = "explicit match avoids closures for Lean extraction"
            )]
            let input = match input {
                Some(id) => Some(find_mapped_relation(direct_map, id)),
                None => None,
            };
            Ok(SurfaceRelationOp::LateralView {
                input,
                function,
                arguments: bind_call_arguments(graph, arguments.as_slice(), scope, sub_map)?,
                table_alias,
                column_aliases,
                outer,
            })
        }
        SurfaceRelationOp::StatSummary { input, statistics } => {
            Ok(SurfaceRelationOp::StatSummary {
                input: find_mapped_relation(direct_map, input),
                statistics,
            })
        }
        SurfaceRelationOp::StatDescribe { input, columns } => Ok(SurfaceRelationOp::StatDescribe {
            input: find_mapped_relation(direct_map, input),
            columns,
        }),
        SurfaceRelationOp::StatCov {
            input,
            left_column,
            right_column,
        } => Ok(SurfaceRelationOp::StatCov {
            input: find_mapped_relation(direct_map, input),
            left_column,
            right_column,
        }),
        SurfaceRelationOp::StatCorr {
            input,
            left_column,
            right_column,
            method,
        } => Ok(SurfaceRelationOp::StatCorr {
            input: find_mapped_relation(direct_map, input),
            left_column,
            right_column,
            method,
        }),
        SurfaceRelationOp::StatCrosstab {
            input,
            left_column,
            right_column,
        } => Ok(SurfaceRelationOp::StatCrosstab {
            input: find_mapped_relation(direct_map, input),
            left_column,
            right_column,
        }),
        SurfaceRelationOp::StatSampleBy {
            input,
            column,
            fractions,
            seed,
        } => Ok(SurfaceRelationOp::StatSampleBy {
            input: find_mapped_relation(direct_map, input),
            column: bind_expression(graph, column, scope, sub_map)?,
            fractions,
            seed,
        }),
        SurfaceRelationOp::FillNa {
            input,
            columns,
            values,
        } => Ok(SurfaceRelationOp::FillNa {
            input: find_mapped_relation(direct_map, input),
            columns,
            values: bind_expr_list(graph, values.as_slice(), scope, sub_map)?,
        }),
        SurfaceRelationOp::DropNa {
            input,
            columns,
            min_non_nulls,
        } => Ok(SurfaceRelationOp::DropNa {
            input: find_mapped_relation(direct_map, input),
            columns,
            min_non_nulls,
        }),
        SurfaceRelationOp::Replace {
            input,
            columns,
            replacements,
        } => Ok(SurfaceRelationOp::Replace {
            input: find_mapped_relation(direct_map, input),
            columns,
            replacements,
        }),
        SurfaceRelationOp::Deduplicate {
            input,
            column_names,
            all_columns_as_keys,
            within_watermark,
        } => Ok(SurfaceRelationOp::Deduplicate {
            input: find_mapped_relation(direct_map, input),
            column_names,
            all_columns_as_keys,
            within_watermark,
        }),
    }
}

fn bind_expression(
    graph: &mut PlanGraph,
    root: ExpressionId,
    scope: &LexicalScope,
    sub_map: &[(RelationId, RelationId)],
) -> PlanResult<ExpressionId> {
    let mut rewriter = BindScopesExpressionRewriter {
        scope,
        sub_map,
        next_positional: 0,
    };
    rewrite_expression(graph, root, true, &mut rewriter)
}

struct BindScopesExpressionRewriter<'a> {
    scope: &'a LexicalScope,
    sub_map: &'a [(RelationId, RelationId)],
    next_positional: usize,
}

impl ExpressionRewriter for BindScopesExpressionRewriter<'_> {
    fn rewrite(
        &mut self,
        graph: &mut PlanGraph,
        _id: ExpressionId,
        expression: Expression,
        mapped: &[Option<ExpressionId>],
    ) -> PlanResult<ExpressionId> {
        let origin = expression.origin;
        match expression.kind {
            ExpressionKind::Placeholder { name } => resolve_placeholder_param(
                graph,
                self.scope,
                &mut self.next_positional,
                name,
                origin,
            ),
            ExpressionKind::SubqueryRef {
                plan_id,
                kind,
                in_values,
                negated,
            } => {
                let Some(target) = self.scope.find_plan_relation(plan_id) else {
                    return Err(PlanError::InvalidIndex { origin });
                };
                let subquery = clone_relation_with_fresh_sites(graph, target, origin)?;
                match kind {
                    SubqueryRefKind::Exists => graph.add_expression(Expression::new(
                        ExpressionKind::Exists { subquery, negated },
                        origin,
                    )),
                    SubqueryRefKind::Scalar => graph.add_expression(Expression::new(
                        ExpressionKind::ScalarSubquery { subquery },
                        origin,
                    )),
                    SubqueryRefKind::In => {
                        let values = remap_mapped_exprs(in_values.as_slice(), mapped, origin)?;
                        if values.is_empty() {
                            return Err(PlanError::InvalidArity { origin });
                        }
                        let left_expression = if values.len() == 1 {
                            values[0]
                        } else {
                            let struct_sym = graph.intern_symbol("struct")?;
                            let args = wrap_unnamed_args(values.as_slice());
                            graph.add_system_call(
                                struct_sym,
                                args,
                                false,
                                None,
                                None,
                                Vec::new(),
                                origin,
                            )?
                        };
                        graph.add_expression(Expression::new(
                            ExpressionKind::InSubquery {
                                expression: left_expression,
                                subquery,
                                negated,
                            },
                            origin,
                        ))
                    }
                }
            }
            ExpressionKind::ScalarSubquery { subquery } => {
                let bound = find_mapped_relation(self.sub_map, subquery);
                graph.add_expression(Expression::new(
                    ExpressionKind::ScalarSubquery { subquery: bound },
                    origin,
                ))
            }
            ExpressionKind::Exists { subquery, negated } => {
                let bound = find_mapped_relation(self.sub_map, subquery);
                graph.add_expression(Expression::new(
                    ExpressionKind::Exists {
                        subquery: bound,
                        negated,
                    },
                    origin,
                ))
            }
            ExpressionKind::InSubquery {
                expression: left_expression,
                subquery,
                negated,
            } => {
                let left_expression = require_mapped_expression(mapped, left_expression, origin)?;
                let bound = find_mapped_relation(self.sub_map, subquery);
                graph.add_expression(Expression::new(
                    ExpressionKind::InSubquery {
                        expression: left_expression,
                        subquery: bound,
                        negated,
                    },
                    origin,
                ))
            }
            ExpressionKind::TableArgument { relation } => {
                let bound = find_mapped_relation(self.sub_map, relation);
                graph.add_expression(Expression::new(
                    ExpressionKind::TableArgument { relation: bound },
                    origin,
                ))
            }
            ExpressionKind::Window(window) => {
                let function = require_mapped_expression(mapped, window.function, origin)?;
                let spec = match window.spec {
                    WindowSpec::Named(name) => {
                        let Some(resolved) = self.scope.find_named_window(graph, name) else {
                            return Err(PlanError::UnsupportedSyntax { origin });
                        };
                        resolved
                    }
                    WindowSpec::Inline {
                        cluster_by,
                        partition_by,
                        order_by,
                        frame,
                    } => WindowSpec::Inline {
                        cluster_by: remap_mapped_exprs(cluster_by.as_slice(), mapped, origin)?,
                        partition_by: remap_mapped_exprs(partition_by.as_slice(), mapped, origin)?,
                        order_by: remap_mapped_sort_orders(order_by.as_slice(), mapped, origin)?,
                        frame: remap_mapped_window_frame(frame, mapped, origin)?,
                    },
                };
                graph.add_expression(Expression::new(
                    ExpressionKind::Window(WindowExpression { function, spec }),
                    origin,
                ))
            }
            other => rebuild_expression_with_mapped_children(graph, other, mapped, origin),
        }
    }
}

fn bind_source_syntax(
    graph: &mut PlanGraph,
    syntax: SourceSyntax,
    scope: &LexicalScope,
    sub_map: &[(RelationId, RelationId)],
) -> PlanResult<SourceSyntax> {
    match syntax {
        SourceSyntax::NamedTable { name, options } => {
            Ok(SourceSyntax::NamedTable { name, options })
        }
        SourceSyntax::DataSource {
            format,
            schema,
            paths,
            options,
            predicates,
            is_streaming,
        } => Ok(SourceSyntax::DataSource {
            format,
            schema,
            paths,
            options,
            predicates: bind_expr_list(graph, predicates.as_slice(), scope, sub_map)?,
            is_streaming,
        }),
        SourceSyntax::TableFunction {
            name,
            arguments,
            options,
        } => Ok(SourceSyntax::TableFunction {
            name,
            arguments: bind_call_arguments(graph, arguments.as_slice(), scope, sub_map)?,
            options,
        }),
        SourceSyntax::DynamicTable {
            name_expression,
            options,
        } => Ok(SourceSyntax::DynamicTable {
            name_expression: bind_expression(graph, name_expression, scope, sub_map)?,
            options,
        }),
    }
}

fn bind_snapshot_selector(
    graph: &mut PlanGraph,
    selector: SnapshotSelector,
    scope: &LexicalScope,
    sub_map: &[(RelationId, RelationId)],
) -> PlanResult<SnapshotSelector> {
    match selector {
        SnapshotSelector::VersionExpression(expr) => Ok(SnapshotSelector::VersionExpression(
            bind_expression(graph, expr, scope, sub_map)?,
        )),
        SnapshotSelector::TimestampExpression(expr) => Ok(SnapshotSelector::TimestampExpression(
            bind_expression(graph, expr, scope, sub_map)?,
        )),
        other => Ok(other),
    }
}

fn bind_select_items(
    graph: &mut PlanGraph,
    items: &[SelectItem],
    scope: &LexicalScope,
    sub_map: &[(RelationId, RelationId)],
) -> PlanResult<Vec<SelectItem>> {
    let mut out = Vec::with_capacity(items.len());
    for item in items {
        out.push(bind_select_item(graph, item, scope, sub_map)?);
    }
    Ok(out)
}

fn bind_select_item(
    graph: &mut PlanGraph,
    item: &SelectItem,
    scope: &LexicalScope,
    sub_map: &[(RelationId, RelationId)],
) -> PlanResult<SelectItem> {
    match item {
        SelectItem::Expression {
            expression,
            alias,
            metadata,
        } => Ok(SelectItem::Expression {
            expression: bind_expression(graph, *expression, scope, sub_map)?,
            alias: *alias,
            metadata: metadata.clone(),
        }),
        SelectItem::Wildcard {
            qualifier,
            plan_id,
            options,
        } => {
            let replace_columns = match &options.replace_columns {
                Some(replaces) => Some(bind_wildcard_replaces(
                    graph,
                    replaces.as_slice(),
                    scope,
                    sub_map,
                )?),
                None => None,
            };
            Ok(SelectItem::Wildcard {
                qualifier: qualifier.clone(),
                plan_id: *plan_id,
                options: WildcardOptions {
                    ilike_pattern: options.ilike_pattern,
                    exclude_columns: options.exclude_columns.clone(),
                    except_columns: options.except_columns.clone(),
                    replace_columns,
                    rename_columns: options.rename_columns.clone(),
                },
            })
        }
        SelectItem::Regex { pattern, plan_id } => Ok(SelectItem::Regex {
            pattern: *pattern,
            plan_id: *plan_id,
        }),
    }
}

fn bind_wildcard_replaces(
    graph: &mut PlanGraph,
    replaces: &[WildcardReplaceColumn],
    scope: &LexicalScope,
    sub_map: &[(RelationId, RelationId)],
) -> PlanResult<Vec<WildcardReplaceColumn>> {
    let mut out = Vec::with_capacity(replaces.len());
    for replace in replaces {
        out.push(WildcardReplaceColumn {
            expression: bind_expression(graph, replace.expression, scope, sub_map)?,
            column_name: replace.column_name,
            as_keyword: replace.as_keyword,
        });
    }
    Ok(out)
}

fn bind_join_keys(
    graph: &mut PlanGraph,
    keys: &[JoinKeyPair],
    scope: &LexicalScope,
    sub_map: &[(RelationId, RelationId)],
) -> PlanResult<Vec<JoinKeyPair>> {
    let mut out = Vec::with_capacity(keys.len());
    for pair in keys {
        out.push(JoinKeyPair {
            left: bind_expression(graph, pair.left, scope, sub_map)?,
            right: bind_expression(graph, pair.right, scope, sub_map)?,
            null_safe: pair.null_safe,
        });
    }
    Ok(out)
}

fn bind_window_items(
    graph: &mut PlanGraph,
    items: &[WindowItem],
    scope: &LexicalScope,
    sub_map: &[(RelationId, RelationId)],
) -> PlanResult<Vec<WindowItem>> {
    let mut out = Vec::with_capacity(items.len());
    for item in items {
        out.push(WindowItem {
            expression: bind_expression(graph, item.expression, scope, sub_map)?,
            alias: item.alias,
        });
    }
    Ok(out)
}

fn bind_sort_orders(
    graph: &mut PlanGraph,
    orders: &[SortOrderExpression],
    scope: &LexicalScope,
    sub_map: &[(RelationId, RelationId)],
) -> PlanResult<Vec<SortOrderExpression>> {
    let mut out = Vec::with_capacity(orders.len());
    for order in orders {
        out.push(SortOrderExpression {
            expression: bind_expression(graph, order.expression, scope, sub_map)?,
            ascending: order.ascending,
            nulls_first: order.nulls_first,
            explicit_direction: order.explicit_direction,
            explicit_nulls: order.explicit_nulls,
        });
    }
    Ok(out)
}

fn bind_value_rows(
    graph: &mut PlanGraph,
    rows: &[Vec<ExpressionId>],
    scope: &LexicalScope,
    sub_map: &[(RelationId, RelationId)],
) -> PlanResult<Vec<Vec<ExpressionId>>> {
    let mut out = Vec::with_capacity(rows.len());
    for row in rows {
        out.push(bind_expr_list(graph, row.as_slice(), scope, sub_map)?);
    }
    Ok(out)
}

fn bind_call_arguments(
    graph: &mut PlanGraph,
    args: &[CallArgument],
    scope: &LexicalScope,
    sub_map: &[(RelationId, RelationId)],
) -> PlanResult<Vec<CallArgument>> {
    let mut out = Vec::with_capacity(args.len());
    for arg in args {
        out.push(CallArgument {
            name: arg.name,
            expression: bind_expression(graph, arg.expression, scope, sub_map)?,
        });
    }
    Ok(out)
}

fn bind_expr_list(
    graph: &mut PlanGraph,
    exprs: &[ExpressionId],
    scope: &LexicalScope,
    sub_map: &[(RelationId, RelationId)],
) -> PlanResult<Vec<ExpressionId>> {
    let mut out = Vec::with_capacity(exprs.len());
    for &id in exprs {
        out.push(bind_expression(graph, id, scope, sub_map)?);
    }
    Ok(out)
}

fn bind_opt_expr(
    graph: &mut PlanGraph,
    expr: Option<ExpressionId>,
    scope: &LexicalScope,
    sub_map: &[(RelationId, RelationId)],
) -> PlanResult<Option<ExpressionId>> {
    match expr {
        Some(id) => Ok(Some(bind_expression(graph, id, scope, sub_map)?)),
        None => Ok(None),
    }
}

fn bind_window_boundary(
    graph: &mut PlanGraph,
    boundary: &WindowFrameBoundary,
    scope: &LexicalScope,
    sub_map: &[(RelationId, RelationId)],
) -> PlanResult<WindowFrameBoundary> {
    match boundary {
        WindowFrameBoundary::Preceding(expr) => Ok(WindowFrameBoundary::Preceding(
            bind_expression(graph, *expr, scope, sub_map)?,
        )),
        WindowFrameBoundary::Following(expr) => Ok(WindowFrameBoundary::Following(
            bind_expression(graph, *expr, scope, sub_map)?,
        )),
        WindowFrameBoundary::Value(expr) => Ok(WindowFrameBoundary::Value(bind_expression(
            graph, *expr, scope, sub_map,
        )?)),
        other => Ok(*other),
    }
}

fn bind_pivot_values(
    graph: &mut PlanGraph,
    values: &[PivotValueSyntax],
    scope: &LexicalScope,
    sub_map: &[(RelationId, RelationId)],
) -> PlanResult<Vec<PivotValueSyntax>> {
    let mut out = Vec::with_capacity(values.len());
    for value in values {
        out.push(PivotValueSyntax {
            values: bind_expr_list(graph, value.values.as_slice(), scope, sub_map)?,
            alias: value.alias,
        });
    }
    Ok(out)
}

fn bind_unpivot_values(
    graph: &mut PlanGraph,
    values: &[UnpivotValueSyntax],
    scope: &LexicalScope,
    sub_map: &[(RelationId, RelationId)],
) -> PlanResult<Vec<UnpivotValueSyntax>> {
    let mut out = Vec::with_capacity(values.len());
    for value in values {
        out.push(UnpivotValueSyntax {
            columns: bind_expr_list(graph, value.columns.as_slice(), scope, sub_map)?,
            alias: value.alias,
        });
    }
    Ok(out)
}

fn wrap_unnamed_args(exprs: &[ExpressionId]) -> Vec<CallArgument> {
    let mut args = Vec::with_capacity(exprs.len());
    for &expression in exprs {
        args.push(CallArgument {
            name: None,
            expression,
        });
    }
    args
}
