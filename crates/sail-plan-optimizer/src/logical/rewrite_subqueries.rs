// SPDX-License-Identifier: Apache-2.0

use alloc::vec;
use alloc::vec::Vec;

use sail_plan_core::error::{PlanError, PlanResult};
use sail_plan_core::graph::{
    Aggregate, AggregateMode, Attribute, AttributeId, BinaryOperator, CallArgument, CaseExpression,
    CastExpression, CastNaming, ColumnReference, DataType, DataTypeId, Deferred, Distinct, Empty,
    Expression, ExpressionId, ExpressionKind, ExpressionProperties, Field, Filter, FunctionCall,
    FunctionDefinition, FunctionKey, FunctionKind, FunctionOptions, FunctionPrimitiveKey, Generate,
    GroupingSetExpr, Join, JoinCondition, JoinKeyPair, JoinKind, Limit, MonotonicId, Origin,
    PlanGraph, Project, Relation, RelationId, RelationKind, RelationSchema, Repartition,
    SeededRandom, SelectItem, Sort, SortOrderExpr, SparkPartitionId, SubqueryAlias, SymbolId,
    TypedValue, UnaryOperator, Value, WindowExpression, WindowItem, WindowRelation, WindowSpec,
};
use sail_plan_core::rewrite::{
    ExpressionRewriter, RelationRewriter, combine_conjuncts, require_mapped_relation,
    rewrite_expression, rewrite_relations, split_conjuncts,
};
use sail_plan_macro::rule;

use crate::logical::helpers::{rebuild_analyzed_expression, remap_relation_children};

/// Mandatory subquery rewriting rule lowering `Exists`, `InSubquery`, `ScalarSubquery`, and
/// `LateralJoin` into relational joins, establishing `Decorrelated`.
#[rule(
    method = run,
    requires(Desugared, ColumnsResolved, FunctionsResolved, WellTyped),
    ensures(Desugared, ColumnsResolved, FunctionsResolved, WellTyped, Decorrelated),
    preserves(),
)]
pub struct RewriteSubqueries;

impl RewriteSubqueries {
    fn run(&self, mut graph: PlanGraph) -> PlanResult<PlanGraph> {
        if !has_any_subquery_or_lateral(&graph) {
            return graph.compact();
        }
        let boolean_type = graph.add_data_type(DataType::Boolean)?;
        let and_name = graph.intern_symbol("and")?;
        let mut rewriter = RewriteSubqueriesRelationRewriter {
            boolean_type,
            and_name,
        };
        let graph = rewrite_relations(graph, &mut rewriter)?;
        graph.compact()
    }
}

fn has_any_subquery_or_lateral(graph: &PlanGraph) -> bool {
    let reachable = graph.reachable_relations();
    for (i, relation) in graph.relations().iter().enumerate() {
        if i < reachable.len() && reachable[i] {
            if matches!(relation.kind, RelationKind::LateralJoin(_)) {
                return true;
            }
            let mut exprs = Vec::new();
            relation.kind.push_root_expressions(&mut exprs);
            if expressions_contain_subquery(graph, exprs.as_slice()) {
                return true;
            }
        }
    }
    false
}

fn expressions_contain_subquery(graph: &PlanGraph, roots: &[ExpressionId]) -> bool {
    let mut stack = roots.to_vec();
    while let Some(id) = stack.pop() {
        if let Some(expr) = graph.expression(id) {
            match expr.kind {
                ExpressionKind::ScalarSubquery { .. }
                | ExpressionKind::Exists { .. }
                | ExpressionKind::InSubquery { .. } => return true,
                _ => expr.push_children(&mut stack),
            }
        }
    }
    false
}

struct RewriteSubqueriesRelationRewriter {
    boolean_type: DataTypeId,
    and_name: SymbolId,
}

impl RelationRewriter for RewriteSubqueriesRelationRewriter {
    fn rewrite(
        &mut self,
        graph: &mut PlanGraph,
        id: RelationId,
        relation: Relation,
        mapped: &[Option<RelationId>],
    ) -> PlanResult<RelationId> {
        let origin = relation.origin;
        match relation.kind {
            RelationKind::LateralJoin(lateral) => {
                let left = require_mapped_relation(mapped, lateral.left, origin)?;
                let right = require_mapped_relation(mapped, lateral.right, origin)?;
                let left_schema = graph.require_relation_schema(left, origin)?.clone();
                let (clean_right, corr_filter) =
                    strip_outer_filter(graph, right, self.boolean_type, self.and_name, origin)?;
                let combined_filter = combine_optional_filters(
                    graph,
                    lateral.condition,
                    corr_filter,
                    self.boolean_type,
                    self.and_name,
                    origin,
                )?;
                let right_schema = graph.require_relation_schema(clean_right, origin)?.clone();
                let (equi_keys, residual_filter) = split_join_equi_keys(
                    graph,
                    combined_filter,
                    &left_schema,
                    &right_schema,
                    self.boolean_type,
                    self.and_name,
                    origin,
                )?;
                let out_schema = build_join_schema(lateral.kind, &left_schema, &right_schema);
                graph.add_relation_detached(Relation {
                    kind: RelationKind::Join(Join {
                        left,
                        right: clean_right,
                        kind: lateral.kind,
                        condition: Deferred::Ready(JoinCondition {
                            equi_keys,
                            filter: residual_filter,
                            null_aware: false,
                        }),
                        join_data_type: None,
                        strategy: Deferred::pending(),
                    }),
                    schema: Deferred::Ready(out_schema),
                    origin,
                })
            }
            RelationKind::Filter(filter) => {
                let mut current = require_mapped_relation(mapped, filter.input, origin)?;
                if !expressions_contain_subquery(graph, &[filter.predicate]) {
                    return graph.add_relation_detached(Relation {
                        kind: RelationKind::Filter(Filter {
                            input: current,
                            predicate: filter.predicate,
                        }),
                        schema: relation.schema,
                        origin,
                    });
                }
                let conjuncts = split_conjuncts(graph, filter.predicate)?;
                let mut residuals = Vec::new();
                current = self.lower_filter_conjuncts(
                    graph,
                    current,
                    conjuncts.as_slice(),
                    mapped,
                    &mut residuals,
                    origin,
                )?;
                let Some(residual_pred) = combine_conjuncts(
                    graph,
                    residuals.as_slice(),
                    self.boolean_type,
                    self.and_name,
                    origin,
                )?
                else {
                    return Ok(current);
                };
                let current_schema = graph.require_relation_schema(current, origin)?.clone();
                graph.add_relation_detached(Relation {
                    kind: RelationKind::Filter(Filter {
                        input: current,
                        predicate: residual_pred,
                    }),
                    schema: Deferred::Ready(current_schema),
                    origin,
                })
            }
            RelationKind::Project(project) => {
                let mapped_input = require_mapped_relation(mapped, project.input, origin)?;
                let (current, items) = self.lower_project_scalar_subqueries(
                    graph,
                    mapped_input,
                    project.items,
                    mapped,
                    origin,
                )?;
                graph.add_relation_detached(Relation {
                    kind: RelationKind::Project(Project {
                        input: current,
                        items,
                    }),
                    schema: relation.schema,
                    origin,
                })
            }
            RelationKind::Aggregate(mut agg) => {
                let mut current = require_mapped_relation(mapped, agg.input, origin)?;
                if expressions_contain_subquery(graph, agg.grouping.as_slice())
                    || expressions_contain_subquery(graph, agg.aggregates.as_slice())
                {
                    let (next_in, new_grouping) = self.lower_expr_list_subqueries(
                        graph,
                        current,
                        agg.grouping,
                        mapped,
                        origin,
                    )?;
                    let (next_in, new_aggs) = self.lower_expr_list_subqueries(
                        graph,
                        next_in,
                        agg.aggregates,
                        mapped,
                        origin,
                    )?;
                    current = next_in;
                    agg.grouping = new_grouping;
                    agg.aggregates = new_aggs;
                }
                agg.input = current;
                graph.add_relation_detached(Relation {
                    kind: RelationKind::Aggregate(agg),
                    schema: relation.schema,
                    origin,
                })
            }
            RelationKind::Sort(mut sort) => {
                let mut current = require_mapped_relation(mapped, sort.input, origin)?;
                if sort_orders_contain_subquery(graph, sort.order.as_slice()) {
                    let (next_in, new_order) = self
                        .lower_sort_orders_subqueries(graph, current, sort.order, mapped, origin)?;
                    current = next_in;
                    sort.order = new_order;
                }
                sort.input = current;
                graph.add_relation_detached(Relation {
                    kind: RelationKind::Sort(sort),
                    schema: relation.schema,
                    origin,
                })
            }
            _ => remap_relation_children(graph, id, relation, mapped),
        }
    }
}

impl RewriteSubqueriesRelationRewriter {
    fn lower_filter_conjuncts(
        &self,
        graph: &mut PlanGraph,
        mut current: RelationId,
        conjuncts: &[ExpressionId],
        mapped: &[Option<RelationId>],
        residuals: &mut Vec<ExpressionId>,
        origin: Origin,
    ) -> PlanResult<RelationId> {
        for &conjunct in conjuncts {
            current = self.lower_single_filter_conjunct(
                graph, current, conjunct, mapped, residuals, origin,
            )?;
        }
        Ok(current)
    }

    fn lower_single_filter_conjunct(
        &self,
        graph: &mut PlanGraph,
        current: RelationId,
        conjunct: ExpressionId,
        mapped: &[Option<RelationId>],
        residuals: &mut Vec<ExpressionId>,
        origin: Origin,
    ) -> PlanResult<RelationId> {
        if let Some((expression, subquery, negated)) =
            unwrap_boolean_in_subquery_filter(graph, conjunct)
        {
            let subquery = remap_subquery_relation(mapped, subquery);
            return self.lower_in_subquery(graph, current, expression, subquery, negated, origin);
        }
        let expr = graph.require_expression(conjunct, origin)?.clone();
        match expr.kind {
            ExpressionKind::Exists { subquery, negated } => {
                let subquery = remap_subquery_relation(mapped, subquery);
                self.lower_exists_subquery(graph, current, subquery, negated, origin)
            }
            ExpressionKind::Unary {
                operator: UnaryOperator::Not,
                expression: inner_id,
            } => {
                let inner = graph.require_expression(inner_id, origin)?.clone();
                match inner.kind {
                    ExpressionKind::Exists { subquery, negated } => {
                        let subquery = remap_subquery_relation(mapped, subquery);
                        self.lower_exists_subquery(graph, current, subquery, !negated, origin)
                    }
                    ExpressionKind::InSubquery {
                        expression,
                        subquery,
                        negated,
                    } => {
                        let subquery = remap_subquery_relation(mapped, subquery);
                        self.lower_in_subquery(
                            graph, current, expression, subquery, !negated, origin,
                        )
                    }
                    _ => {
                        let (next_input, rewritten_expr) = self.lower_scalar_subqueries_in_expr(
                            graph, current, conjunct, mapped, origin,
                        )?;
                        residuals.push(rewritten_expr);
                        Ok(next_input)
                    }
                }
            }
            ExpressionKind::InSubquery {
                expression,
                subquery,
                negated,
            } => {
                let subquery = remap_subquery_relation(mapped, subquery);
                self.lower_in_subquery(graph, current, expression, subquery, negated, origin)
            }
            _ => {
                let (next_input, rewritten_expr) =
                    self.lower_scalar_subqueries_in_expr(graph, current, conjunct, mapped, origin)?;
                residuals.push(rewritten_expr);
                Ok(next_input)
            }
        }
    }

    fn lower_exists_subquery(
        &self,
        graph: &mut PlanGraph,
        left: RelationId,
        subquery: RelationId,
        negated: bool,
        origin: Origin,
    ) -> PlanResult<RelationId> {
        let left_schema = graph.require_relation_schema(left, origin)?.clone();
        let (stripped_sub, exists_offset, zero_limit) =
            strip_exists_top_limit_and_sort(graph, subquery, origin)?;
        if zero_limit {
            if negated {
                return Ok(left);
            }
            return graph.add_relation_detached(Relation {
                kind: RelationKind::Empty(Empty {
                    produce_one_row: false,
                }),
                schema: Deferred::Ready(left_schema),
                origin,
            });
        }
        let (clean_sub, corr_filter) = strip_outer_filter(
            graph,
            stripped_sub,
            self.boolean_type,
            self.and_name,
            origin,
        )?;
        let right_schema = graph.require_relation_schema(clean_sub, origin)?.clone();
        let (equi_keys, residual_filter) = split_join_equi_keys(
            graph,
            corr_filter,
            &left_schema,
            &right_schema,
            self.boolean_type,
            self.and_name,
            origin,
        )?;
        if exists_offset > 0 {
            return lower_exists_with_offset(
                graph,
                left,
                &left_schema,
                clean_sub,
                &right_schema,
                equi_keys,
                residual_filter,
                exists_offset,
                negated,
                self.boolean_type,
                origin,
            );
        }
        let kind = if negated {
            JoinKind::LeftAnti
        } else {
            JoinKind::LeftSemi
        };
        graph.add_relation_detached(Relation {
            kind: RelationKind::Join(Join {
                left,
                right: clean_sub,
                kind,
                condition: Deferred::Ready(JoinCondition {
                    equi_keys,
                    filter: residual_filter,
                    null_aware: false,
                }),
                join_data_type: None,
                strategy: Deferred::pending(),
            }),
            schema: Deferred::Ready(left_schema),
            origin,
        })
    }

    fn lower_expr_list_subqueries(
        &self,
        graph: &mut PlanGraph,
        mut current: RelationId,
        exprs: Vec<ExpressionId>,
        mapped: &[Option<RelationId>],
        origin: Origin,
    ) -> PlanResult<(RelationId, Vec<ExpressionId>)> {
        let mut out = Vec::with_capacity(exprs.len());
        for expr in exprs {
            let (next, rewritten) =
                self.lower_scalar_subqueries_in_expr(graph, current, expr, mapped, origin)?;
            current = next;
            out.push(rewritten);
        }
        Ok((current, out))
    }

    fn lower_sort_orders_subqueries(
        &self,
        graph: &mut PlanGraph,
        mut current: RelationId,
        orders: Vec<SortOrderExpr>,
        mapped: &[Option<RelationId>],
        origin: Origin,
    ) -> PlanResult<(RelationId, Vec<SortOrderExpr>)> {
        let mut out = Vec::with_capacity(orders.len());
        for o in orders {
            let (next, rewritten) =
                self.lower_scalar_subqueries_in_expr(graph, current, o.expression, mapped, origin)?;
            current = next;
            out.push(SortOrderExpr {
                expression: rewritten,
                ascending: o.ascending,
                nulls_first: o.nulls_first,
                explicit_direction: o.explicit_direction,
                explicit_nulls: o.explicit_nulls,
            });
        }
        Ok((current, out))
    }

    fn lower_in_subquery(
        &self,
        graph: &mut PlanGraph,
        left: RelationId,
        lhs_expr: ExpressionId,
        subquery: RelationId,
        negated: bool,
        origin: Origin,
    ) -> PlanResult<RelationId> {
        let left_schema = graph.require_relation_schema(left, origin)?.clone();
        let (clean_sub, corr_filter) =
            strip_outer_filter(graph, subquery, self.boolean_type, self.and_name, origin)?;
        let sub_schema = graph.require_relation_schema(clean_sub, origin)?.clone();
        let Some(first_attr) = sub_schema.attributes.first().cloned() else {
            return Err(PlanError::InvalidProjection { origin });
        };
        let rhs_col = graph.add_expression(Expression {
            kind: ExpressionKind::Column(ColumnReference::Resolved(first_attr.id)),
            field: Deferred::Ready(first_attr.field),
            properties: Deferred::Ready(ExpressionProperties::pure_total()),
            origin,
        })?;
        let (mut equi_keys, residual_filter) = split_join_equi_keys(
            graph,
            corr_filter,
            &left_schema,
            &sub_schema,
            self.boolean_type,
            self.and_name,
            origin,
        )?;
        let (coerced_lhs, coerced_rhs) =
            coerce_in_subquery_key_pair(graph, lhs_expr, rhs_col, origin)?;
        equi_keys.push(JoinKeyPair {
            left: coerced_lhs,
            right: coerced_rhs,
            null_safe: false,
        });
        let kind = if negated {
            JoinKind::LeftAnti
        } else {
            JoinKind::LeftSemi
        };
        graph.add_relation_detached(Relation {
            kind: RelationKind::Join(Join {
                left,
                right: clean_sub,
                kind,
                condition: Deferred::Ready(JoinCondition {
                    equi_keys,
                    filter: residual_filter,
                    null_aware: negated,
                }),
                join_data_type: None,
                strategy: Deferred::pending(),
            }),
            schema: Deferred::Ready(left_schema),
            origin,
        })
    }

    fn lower_project_scalar_subqueries(
        &self,
        graph: &mut PlanGraph,
        mut current: RelationId,
        items: Vec<SelectItem>,
        mapped: &[Option<RelationId>],
        origin: Origin,
    ) -> PlanResult<(RelationId, Vec<SelectItem>)> {
        let mut out = Vec::with_capacity(items.len());
        for item in items {
            let (next, rewritten) =
                self.lower_project_item_subqueries(graph, current, item, mapped, origin)?;
            current = next;
            out.push(rewritten);
        }
        Ok((current, out))
    }

    fn lower_project_item_subqueries(
        &self,
        graph: &mut PlanGraph,
        current: RelationId,
        item: SelectItem,
        mapped: &[Option<RelationId>],
        origin: Origin,
    ) -> PlanResult<(RelationId, SelectItem)> {
        match item {
            SelectItem::Expression {
                expression,
                alias,
                metadata,
            } => {
                let (next, rewritten) = self
                    .lower_scalar_subqueries_in_expr(graph, current, expression, mapped, origin)?;
                Ok((
                    next,
                    SelectItem::Expression {
                        expression: rewritten,
                        alias,
                        metadata,
                    },
                ))
            }
            other => Ok((current, other)),
        }
    }

    fn lower_scalar_subqueries_in_expr(
        &self,
        graph: &mut PlanGraph,
        current: RelationId,
        root: ExpressionId,
        mapped: &[Option<RelationId>],
        _origin: Origin,
    ) -> PlanResult<(RelationId, ExpressionId)> {
        if !expressions_contain_subquery(graph, &[root]) {
            return Ok((current, root));
        }
        let mut rewriter = ScalarSubqueryExtractor {
            current,
            mapped_rels: mapped,
            boolean_type: self.boolean_type,
            and_name: self.and_name,
        };
        let rewritten = rewrite_expression(graph, root, false, &mut rewriter)?;
        Ok((rewriter.current, rewritten))
    }
}

struct ScalarSubqueryExtractor<'a> {
    current: RelationId,
    mapped_rels: &'a [Option<RelationId>],
    boolean_type: DataTypeId,
    and_name: SymbolId,
}

impl ExpressionRewriter for ScalarSubqueryExtractor<'_> {
    fn rewrite(
        &mut self,
        graph: &mut PlanGraph,
        _id: ExpressionId,
        expression: Expression,
        mapped: &[Option<ExpressionId>],
    ) -> PlanResult<ExpressionId> {
        let origin = expression.origin;
        let orig_nullable = match &expression.field {
            Deferred::Ready(f) => f.nullable,
            Deferred::Pending(_) => true,
        };
        match expression.kind {
            ExpressionKind::ScalarSubquery { subquery } => {
                let subquery = remap_subquery_relation(self.mapped_rels, subquery);
                let left_schema = graph.require_relation_schema(self.current, origin)?.clone();
                let orig_sub_schema = graph.require_relation_schema(subquery, origin)?.clone();
                let Some(first_attr) = orig_sub_schema.attributes.first().cloned() else {
                    return Err(PlanError::InvalidProjection { origin });
                };
                let (clean_sub, corr_filter) =
                    strip_outer_filter(graph, subquery, self.boolean_type, self.and_name, origin)?;
                let sub_schema = graph.require_relation_schema(clean_sub, origin)?.clone();
                let (equi_keys, residual_filter) = split_join_equi_keys(
                    graph,
                    corr_filter,
                    &left_schema,
                    &sub_schema,
                    self.boolean_type,
                    self.and_name,
                    origin,
                )?;
                let is_uncorrelated = equi_keys.is_empty() && residual_filter.is_none();
                let limited_sub = if is_uncorrelated {
                    graph.add_relation_detached(Relation {
                        kind: RelationKind::Limit(Limit {
                            input: clean_sub,
                            skip: None,
                            fetch: None,
                            resolved_skip: None,
                            resolved_fetch: Some(1),
                        }),
                        schema: Deferred::Ready(sub_schema.clone()),
                        origin,
                    })?
                } else {
                    clean_sub
                };
                let out_schema = build_join_schema(JoinKind::LeftOuter, &left_schema, &sub_schema);
                let joined = graph.add_relation_detached(Relation {
                    kind: RelationKind::Join(Join {
                        left: self.current,
                        right: limited_sub,
                        kind: JoinKind::LeftOuter,
                        condition: Deferred::Ready(JoinCondition {
                            equi_keys,
                            filter: residual_filter,
                            null_aware: false,
                        }),
                        join_data_type: None,
                        strategy: Deferred::pending(),
                    }),
                    schema: Deferred::Ready(out_schema),
                    origin,
                })?;
                self.current = joined;
                let mut col_field = first_attr.field.clone();
                col_field.nullable = orig_nullable;
                let col_expr = graph.add_expression(Expression {
                    kind: ExpressionKind::Column(ColumnReference::Resolved(first_attr.id)),
                    field: Deferred::Ready(col_field),
                    properties: Deferred::Ready(ExpressionProperties::pure_total()),
                    origin,
                })?;
                if !is_uncorrelated && is_zero_on_empty_count_subquery(graph, clean_sub) {
                    wrap_zero_on_null_i64(
                        graph,
                        col_expr,
                        first_attr.field.name,
                        first_attr.field.data_type,
                        self.boolean_type,
                        orig_nullable,
                        origin,
                    )
                } else {
                    Ok(col_expr)
                }
            }
            ExpressionKind::Exists { subquery, negated } => {
                let subquery = remap_subquery_relation(self.mapped_rels, subquery);
                self.lower_value_exists(graph, subquery, negated, orig_nullable, origin)
            }
            ExpressionKind::InSubquery {
                expression: lhs_id,
                subquery,
                negated,
            } => {
                let subquery = remap_subquery_relation(self.mapped_rels, subquery);
                let lhs =
                    sail_plan_core::rewrite::require_mapped_expression(mapped, lhs_id, origin)?;
                self.lower_value_in_subquery(graph, lhs, subquery, negated, orig_nullable, origin)
            }
            _ => rebuild_analyzed_expression(graph, expression, mapped),
        }
    }
}

fn is_zero_on_empty_count_subquery(graph: &PlanGraph, rel_id: RelationId) -> bool {
    let mut cur = rel_id;
    let mut depth = 0usize;
    let mut done = false;
    let mut is_count = false;
    while depth < 4 && !done {
        depth += 1;
        match graph.relation(cur) {
            Some(rel) => match &rel.kind {
                RelationKind::Aggregate(agg) => {
                    is_count = agg.aggregates.len() == 1
                        && is_count_aggregate_expr(graph, agg.aggregates[0]);
                    done = true;
                }
                RelationKind::Project(proj) => {
                    cur = proj.input;
                }
                RelationKind::SubqueryAlias(alias) => {
                    cur = alias.input;
                }
                _ => {
                    done = true;
                }
            },
            None => {
                done = true;
            }
        }
    }
    is_count
}

fn is_count_aggregate_expr(graph: &PlanGraph, expr_id: ExpressionId) -> bool {
    let Some(expr) = graph.expression(expr_id) else {
        return false;
    };
    if let ExpressionKind::FunctionCall(call) = &expr.kind
        && let Deferred::Ready(fn_id) = call.function
        && let Some(def) = graph.resources().function(fn_id)
        && let Some(name) = graph.symbols().get(def.key.name)
    {
        return name.eq_ignore_ascii_case("count") || name.eq_ignore_ascii_case("count_if");
    }
    false
}

fn wrap_zero_on_null_i64(
    graph: &mut PlanGraph,
    col_expr: ExpressionId,
    name: SymbolId,
    int64_type: DataTypeId,
    boolean_type: DataTypeId,
    nullable: bool,
    origin: Origin,
) -> PlanResult<ExpressionId> {
    let Some(DataType::Int64) = graph.data_type(int64_type) else {
        return Ok(col_expr);
    };
    let is_null = graph.add_expression(Expression {
        kind: ExpressionKind::Unary {
            operator: UnaryOperator::IsNull,
            expression: col_expr,
        },
        field: Deferred::Ready(Field::new(name, boolean_type, false)),
        properties: Deferred::Ready(ExpressionProperties::pure_total()),
        origin,
    })?;
    let zero_val = graph.add_value(Value::Int64(0))?;
    let zero_lit = graph.add_expression(Expression {
        kind: ExpressionKind::Literal(TypedValue {
            data_type: int64_type,
            value: Some(zero_val),
        }),
        field: Deferred::Ready(Field::new(name, int64_type, false)),
        properties: Deferred::Ready(ExpressionProperties::pure_total()),
        origin,
    })?;
    graph.add_expression(Expression {
        kind: ExpressionKind::Case(CaseExpression {
            operand: None,
            when_then: vec![(is_null, zero_lit)],
            else_expr: Some(col_expr),
        }),
        field: Deferred::Ready(Field::new(name, int64_type, nullable)),
        properties: Deferred::Ready(ExpressionProperties::pure_total()),
        origin,
    })
}

fn remap_subquery_relation(mapped: &[Option<RelationId>], id: RelationId) -> RelationId {
    match mapped.get(id.0 as usize) {
        Some(Some(remapped)) => *remapped,
        _ => id,
    }
}

impl ScalarSubqueryExtractor<'_> {
    fn lower_value_exists(
        &mut self,
        graph: &mut PlanGraph,
        subquery: RelationId,
        negated: bool,
        nullable: bool,
        origin: Origin,
    ) -> PlanResult<ExpressionId> {
        let left_schema = graph.require_relation_schema(self.current, origin)?.clone();
        let (stripped_sub, _, zero_limit) =
            strip_exists_top_limit_and_sort(graph, subquery, origin)?;
        if zero_limit {
            let val = graph.add_value(Value::Boolean(negated))?;
            let name = graph.intern_symbol("exists")?;
            return graph.add_expression(Expression {
                kind: ExpressionKind::Literal(TypedValue {
                    data_type: self.boolean_type,
                    value: Some(val),
                }),
                field: Deferred::Ready(Field::new(name, self.boolean_type, nullable)),
                properties: Deferred::Ready(ExpressionProperties::pure_total()),
                origin,
            });
        }
        let (clean_sub, corr_filter) = strip_outer_filter(
            graph,
            stripped_sub,
            self.boolean_type,
            self.and_name,
            origin,
        )?;
        let sub_schema = graph.require_relation_schema(clean_sub, origin)?.clone();
        let (mut equi_keys, residual_filter) = split_join_equi_keys(
            graph,
            corr_filter,
            &left_schema,
            &sub_schema,
            self.boolean_type,
            self.and_name,
            origin,
        )?;
        let (dedup_sub, dedup_schema) = if residual_filter.is_none() {
            if equi_keys.is_empty() {
                let lim = graph.add_relation_detached(Relation {
                    kind: RelationKind::Limit(Limit {
                        input: clean_sub,
                        skip: None,
                        fetch: None,
                        resolved_skip: None,
                        resolved_fetch: Some(1),
                    }),
                    schema: Deferred::Ready(sub_schema),
                    origin,
                })?;
                let lim_schema = graph.require_relation_schema(lim, origin)?.clone();
                (lim, lim_schema)
            } else {
                let (proj_sub, proj_schema, new_keys) =
                    project_subquery_equi_keys(graph, clean_sub, equi_keys.as_slice(), origin)?;
                equi_keys = new_keys;
                (proj_sub, proj_schema)
            }
        } else {
            (clean_sub, sub_schema)
        };
        let (marked_sub, mark_attr) = build_exists_marker_relation(
            graph,
            dedup_sub,
            &dedup_schema,
            self.boolean_type,
            origin,
        )?;
        let marked_schema = graph.require_relation_schema(marked_sub, origin)?.clone();
        let out_schema = build_join_schema(JoinKind::LeftOuter, &left_schema, &marked_schema);
        let joined = graph.add_relation_detached(Relation {
            kind: RelationKind::Join(Join {
                left: self.current,
                right: marked_sub,
                kind: JoinKind::LeftOuter,
                condition: Deferred::Ready(JoinCondition {
                    equi_keys,
                    filter: residual_filter,
                    null_aware: false,
                }),
                join_data_type: None,
                strategy: Deferred::pending(),
            }),
            schema: Deferred::Ready(out_schema),
            origin,
        })?;
        self.current = joined;
        build_marker_check_expr(
            graph,
            mark_attr,
            negated,
            self.boolean_type,
            nullable,
            origin,
        )
    }

    fn lower_value_in_subquery(
        &mut self,
        graph: &mut PlanGraph,
        lhs: ExpressionId,
        subquery: RelationId,
        negated: bool,
        nullable: bool,
        origin: Origin,
    ) -> PlanResult<ExpressionId> {
        let left_schema = graph.require_relation_schema(self.current, origin)?.clone();
        let (clean_sub, corr_filter) =
            strip_outer_filter(graph, subquery, self.boolean_type, self.and_name, origin)?;
        let sub_schema = graph.require_relation_schema(clean_sub, origin)?.clone();
        let Some(first_attr) = sub_schema.attributes.first().cloned() else {
            return Err(PlanError::InvalidProjection { origin });
        };
        let (mut equi_keys, residual_filter) = split_join_equi_keys(
            graph,
            corr_filter,
            &left_schema,
            &sub_schema,
            self.boolean_type,
            self.and_name,
            origin,
        )?;
        let rhs_col = graph.add_expression(Expression {
            kind: ExpressionKind::Column(ColumnReference::Resolved(first_attr.id)),
            field: Deferred::Ready(first_attr.field),
            properties: Deferred::Ready(ExpressionProperties::pure_total()),
            origin,
        })?;
        let (coerced_lhs, coerced_rhs) = coerce_in_subquery_key_pair(graph, lhs, rhs_col, origin)?;
        equi_keys.push(JoinKeyPair {
            left: coerced_lhs,
            right: coerced_rhs,
            null_safe: false,
        });
        let (dedup_sub, dedup_schema) = if residual_filter.is_none() {
            let (proj_sub, proj_schema, new_keys) =
                project_subquery_equi_keys(graph, clean_sub, equi_keys.as_slice(), origin)?;
            equi_keys = new_keys;
            (proj_sub, proj_schema)
        } else {
            (clean_sub, sub_schema)
        };
        let (marked_sub, mark_attr) = build_exists_marker_relation(
            graph,
            dedup_sub,
            &dedup_schema,
            self.boolean_type,
            origin,
        )?;
        let marked_schema = graph.require_relation_schema(marked_sub, origin)?.clone();
        let out_schema = build_join_schema(JoinKind::LeftOuter, &left_schema, &marked_schema);
        let joined = graph.add_relation_detached(Relation {
            kind: RelationKind::Join(Join {
                left: self.current,
                right: marked_sub,
                kind: JoinKind::LeftOuter,
                condition: Deferred::Ready(JoinCondition {
                    equi_keys,
                    filter: residual_filter,
                    null_aware: negated,
                }),
                join_data_type: None,
                strategy: Deferred::pending(),
            }),
            schema: Deferred::Ready(out_schema),
            origin,
        })?;
        self.current = joined;
        build_marker_check_expr(
            graph,
            mark_attr,
            negated,
            self.boolean_type,
            nullable,
            origin,
        )
    }
}

fn project_one_subquery_equi_key(
    graph: &mut PlanGraph,
    pair: JoinKeyPair,
    origin: Origin,
) -> PlanResult<(SelectItem, Attribute, JoinKeyPair)> {
    let (rhs_field, rhs_props) =
        graph.require_expression_field_and_properties(pair.right, origin)?;
    let rhs_field = rhs_field.clone();
    let attr_id = graph.allocate_attribute_id()?;
    let attr = Attribute {
        id: attr_id,
        field: rhs_field.clone(),
    };
    let item = SelectItem::Expression {
        expression: pair.right,
        alias: Some(rhs_field.name),
        metadata: None,
    };
    let new_rhs = graph.add_expression(Expression {
        kind: ExpressionKind::Column(ColumnReference::Resolved(attr_id)),
        field: Deferred::Ready(rhs_field),
        properties: Deferred::Ready(rhs_props),
        origin,
    })?;
    let new_key = JoinKeyPair {
        left: pair.left,
        right: new_rhs,
        null_safe: pair.null_safe,
    };
    Ok((item, attr, new_key))
}

fn project_subquery_equi_keys(
    graph: &mut PlanGraph,
    sub: RelationId,
    equi_keys: &[JoinKeyPair],
    origin: Origin,
) -> PlanResult<(RelationId, RelationSchema, Vec<JoinKeyPair>)> {
    let mut items = Vec::with_capacity(equi_keys.len());
    let mut attrs = Vec::with_capacity(equi_keys.len());
    let mut new_keys = Vec::with_capacity(equi_keys.len());
    for pair in equi_keys {
        let (item, attr, new_key) = project_one_subquery_equi_key(graph, *pair, origin)?;
        items.push(item);
        attrs.push(attr);
        new_keys.push(new_key);
    }
    let proj_schema = RelationSchema::new(attrs);
    let proj = graph.add_relation_detached(Relation {
        kind: RelationKind::Project(Project { input: sub, items }),
        schema: Deferred::Ready(proj_schema.clone()),
        origin,
    })?;
    Ok((proj, proj_schema, new_keys))
}

fn build_exists_marker_relation(
    graph: &mut PlanGraph,
    sub: RelationId,
    sub_schema: &RelationSchema,
    boolean_type: DataTypeId,
    origin: Origin,
) -> PlanResult<(RelationId, Attribute)> {
    let distinct_sub = graph.add_relation_detached(Relation {
        kind: RelationKind::Distinct(Distinct {
            input: sub,
            on_exprs: None,
        }),
        schema: Deferred::Ready(sub_schema.clone()),
        origin,
    })?;
    let mark_name = graph.intern_symbol("__sail_subquery_mark")?;
    let true_val = graph.add_value(Value::Boolean(true))?;
    let true_expr = graph.add_expression(Expression {
        kind: ExpressionKind::Literal(TypedValue {
            data_type: boolean_type,
            value: Some(true_val),
        }),
        field: Deferred::Ready(Field::new(mark_name, boolean_type, false)),
        properties: Deferred::Ready(ExpressionProperties::pure_total()),
        origin,
    })?;
    let mark_attr_id = graph.allocate_attribute_id()?;
    let mark_attr = Attribute {
        id: mark_attr_id,
        field: Field::new(mark_name, boolean_type, false),
    };
    let mut items = Vec::with_capacity(sub_schema.attributes.len() + 1);
    let mut attrs = Vec::with_capacity(sub_schema.attributes.len() + 1);
    append_passthrough_select_items(
        graph,
        sub_schema.attributes.as_slice(),
        origin,
        &mut items,
        &mut attrs,
    )?;
    items.push(SelectItem::Expression {
        expression: true_expr,
        alias: Some(mark_name),
        metadata: None,
    });
    attrs.push(mark_attr.clone());
    let proj = graph.add_relation_detached(Relation {
        kind: RelationKind::Project(Project {
            input: distinct_sub,
            items,
        }),
        schema: Deferred::Ready(RelationSchema::new(attrs)),
        origin,
    })?;
    Ok((proj, mark_attr))
}

fn append_passthrough_select_items(
    graph: &mut PlanGraph,
    attributes: &[Attribute],
    origin: Origin,
    items: &mut Vec<SelectItem>,
    attrs: &mut Vec<Attribute>,
) -> PlanResult<()> {
    for a in attributes {
        let col_expr = graph.add_expression(Expression {
            kind: ExpressionKind::Column(ColumnReference::Resolved(a.id)),
            field: Deferred::Ready(a.field.clone()),
            properties: Deferred::Ready(ExpressionProperties::pure_total()),
            origin,
        })?;
        items.push(SelectItem::Expression {
            expression: col_expr,
            alias: Some(a.field.name),
            metadata: None,
        });
        attrs.push(a.clone());
    }
    Ok(())
}

fn build_marker_check_expr(
    graph: &mut PlanGraph,
    mark_attr: Attribute,
    negated: bool,
    boolean_type: DataTypeId,
    nullable: bool,
    origin: Origin,
) -> PlanResult<ExpressionId> {
    let mut nullable_field = mark_attr.field;
    nullable_field.nullable = true;
    let mark_col = graph.add_expression(Expression {
        kind: ExpressionKind::Column(ColumnReference::Resolved(mark_attr.id)),
        field: Deferred::Ready(nullable_field),
        properties: Deferred::Ready(ExpressionProperties::pure_total()),
        origin,
    })?;
    let op = if negated {
        UnaryOperator::IsNull
    } else {
        UnaryOperator::IsNotNull
    };
    let check_name = graph.intern_symbol("exists")?;
    let check_expr = graph.add_expression(Expression {
        kind: ExpressionKind::Unary {
            operator: op,
            expression: mark_col,
        },
        field: Deferred::Ready(Field::new(check_name, boolean_type, false)),
        properties: Deferred::Ready(ExpressionProperties::pure_total()),
        origin,
    })?;
    if nullable {
        graph.add_expression(Expression {
            kind: ExpressionKind::Cast(CastExpression {
                expression: check_expr,
                target_type: boolean_type,
                naming: CastNaming::Cast,
                is_try: false,
            }),
            field: Deferred::Ready(Field::new(check_name, boolean_type, true)),
            properties: Deferred::Ready(ExpressionProperties::pure_total()),
            origin,
        })
    } else {
        Ok(check_expr)
    }
}

enum OuterFilterWrapper {
    Project(Project, RelationSchema, Origin),
    Aggregate(Aggregate, RelationSchema, Origin),
    SubqueryAlias(SubqueryAlias, RelationSchema, Origin),
    Distinct(Distinct, RelationSchema, Origin),
    NonCorrFilter(Filter, RelationSchema, Origin),
    JoinLeft(Join, RelationSchema, Origin),
    JoinRight(Join, RelationSchema, Origin),
    Window(WindowRelation, RelationSchema, Origin),
    Generate(Generate, RelationSchema, Origin),
    Sort(Sort, RelationSchema, Origin),
    Repartition(Repartition, RelationSchema, Origin),
    MonotonicId(MonotonicId, RelationSchema, Origin),
    SparkPartitionId(SparkPartitionId, RelationSchema, Origin),
    SeededRandom(SeededRandom, RelationSchema, Origin),
}

enum FoundCorrSite {
    Filter(Filter, RelationSchema, Origin),
    JoinCondition(Join, RelationSchema, Origin),
    JoinBoth(Join, RelationSchema, Origin),
}

type UnwrappedSubqueryFilter = (Vec<OuterFilterWrapper>, Option<FoundCorrSite>);

fn relation_contains_outer_ref(graph: &PlanGraph, root: RelationId) -> bool {
    let mut stack = vec![root];
    let max_visits = graph.relations().len() + 1;
    let mut visits = 0usize;
    let mut found = false;
    while !found && visits < max_visits {
        visits += 1;
        match stack.pop() {
            Some(rel_id) => {
                if let Some(rel) = graph.relation(rel_id) {
                    if let RelationKind::Filter(filter) = &rel.kind
                        && expression_has_outer_ref(graph, filter.predicate)
                    {
                        found = true;
                    } else if let RelationKind::Join(join) = &rel.kind
                        && let Deferred::Ready(cond) = &join.condition
                        && let Some(f) = cond.filter
                        && expression_has_outer_ref(graph, f)
                    {
                        found = true;
                    } else {
                        rel.kind.push_inputs(&mut stack);
                    }
                }
            }
            None => {
                visits = max_visits;
            }
        }
    }
    found
}

enum JoinUnwrapDir {
    Left,
    Right,
    Both,
    None,
}

fn classify_join_for_unwrap(graph: &PlanGraph, join: &Join) -> JoinUnwrapDir {
    let left_corr = relation_contains_outer_ref(graph, join.left);
    let right_corr = relation_contains_outer_ref(graph, join.right);
    if left_corr && right_corr && matches!(join.kind, JoinKind::Inner | JoinKind::Cross) {
        JoinUnwrapDir::Both
    } else if left_corr
        && !right_corr
        && matches!(
            join.kind,
            JoinKind::Inner
                | JoinKind::Cross
                | JoinKind::LeftOuter
                | JoinKind::LeftSemi
                | JoinKind::LeftAnti
        )
    {
        JoinUnwrapDir::Left
    } else if right_corr
        && !left_corr
        && matches!(
            join.kind,
            JoinKind::Inner | JoinKind::Cross | JoinKind::RightOuter
        )
    {
        JoinUnwrapDir::Right
    } else {
        JoinUnwrapDir::None
    }
}

fn unwrap_subquery_to_filter(
    graph: &PlanGraph,
    subquery: RelationId,
    origin: Origin,
) -> PlanResult<UnwrappedSubqueryFilter> {
    let mut wrappers: Vec<OuterFilterWrapper> = Vec::new();
    let mut current = subquery;
    let mut depth = 0usize;
    let mut found_site: Option<FoundCorrSite> = None;
    let mut keep_going = true;
    while depth < 24 && keep_going {
        depth += 1;
        let rel = graph.require_relation(current, origin)?.clone();
        match rel.schema {
            Deferred::Ready(rel_schema) => match rel.kind {
                RelationKind::Filter(filter) => {
                    if expression_has_outer_ref(graph, filter.predicate) {
                        found_site = Some(FoundCorrSite::Filter(filter, rel_schema, rel.origin));
                        keep_going = false;
                    } else {
                        current = filter.input;
                        wrappers.push(OuterFilterWrapper::NonCorrFilter(
                            filter, rel_schema, rel.origin,
                        ));
                    }
                }
                RelationKind::Project(proj) => {
                    current = proj.input;
                    wrappers.push(OuterFilterWrapper::Project(proj, rel_schema, rel.origin));
                }
                RelationKind::Aggregate(agg) => {
                    current = agg.input;
                    wrappers.push(OuterFilterWrapper::Aggregate(agg, rel_schema, rel.origin));
                }
                RelationKind::SubqueryAlias(alias) => {
                    current = alias.input;
                    wrappers.push(OuterFilterWrapper::SubqueryAlias(
                        alias, rel_schema, rel.origin,
                    ));
                }
                RelationKind::Distinct(distinct) => {
                    current = distinct.input;
                    wrappers.push(OuterFilterWrapper::Distinct(
                        distinct, rel_schema, rel.origin,
                    ));
                }
                RelationKind::Window(win) => {
                    current = win.input;
                    wrappers.push(OuterFilterWrapper::Window(win, rel_schema, rel.origin));
                }
                RelationKind::Generate(gen_node) => {
                    current = gen_node.input;
                    wrappers.push(OuterFilterWrapper::Generate(
                        gen_node, rel_schema, rel.origin,
                    ));
                }
                RelationKind::Sort(sort) => {
                    current = sort.input;
                    wrappers.push(OuterFilterWrapper::Sort(sort, rel_schema, rel.origin));
                }
                RelationKind::Repartition(rep) => {
                    current = rep.input;
                    wrappers.push(OuterFilterWrapper::Repartition(rep, rel_schema, rel.origin));
                }
                RelationKind::MonotonicId(mono) => {
                    current = mono.input;
                    wrappers.push(OuterFilterWrapper::MonotonicId(
                        mono, rel_schema, rel.origin,
                    ));
                }
                RelationKind::SparkPartitionId(sp) => {
                    current = sp.input;
                    wrappers.push(OuterFilterWrapper::SparkPartitionId(
                        sp, rel_schema, rel.origin,
                    ));
                }
                RelationKind::SeededRandom(sr) => {
                    current = sr.input;
                    wrappers.push(OuterFilterWrapper::SeededRandom(sr, rel_schema, rel.origin));
                }
                RelationKind::Join(join) => match classify_unwrap_join_step(graph, &join) {
                    UnwrapJoinStep::Condition => {
                        found_site =
                            Some(FoundCorrSite::JoinCondition(join, rel_schema, rel.origin));
                        keep_going = false;
                    }
                    UnwrapJoinStep::Left => {
                        current = join.left;
                        wrappers.push(OuterFilterWrapper::JoinLeft(join, rel_schema, rel.origin));
                    }
                    UnwrapJoinStep::Right => {
                        current = join.right;
                        wrappers.push(OuterFilterWrapper::JoinRight(join, rel_schema, rel.origin));
                    }
                    UnwrapJoinStep::Both => {
                        found_site = Some(FoundCorrSite::JoinBoth(join, rel_schema, rel.origin));
                        keep_going = false;
                    }
                    UnwrapJoinStep::None => {
                        keep_going = false;
                    }
                },
                _ => {
                    keep_going = false;
                }
            },
            Deferred::Pending(_) => {
                keep_going = false;
            }
        }
    }
    Ok((wrappers, found_site))
}

fn coerce_in_subquery_key_pair(
    graph: &mut PlanGraph,
    lhs: ExpressionId,
    rhs: ExpressionId,
    origin: Origin,
) -> PlanResult<(ExpressionId, ExpressionId)> {
    let Some(lhs_field) = graph.expression_field(lhs).cloned() else {
        return Ok((lhs, rhs));
    };
    let Some(rhs_field) = graph.expression_field(rhs).cloned() else {
        return Ok((lhs, rhs));
    };
    let Some(lhs_dt) = graph.data_type(lhs_field.data_type).cloned() else {
        return Ok((lhs, rhs));
    };
    let Some(rhs_dt) = graph.data_type(rhs_field.data_type).cloned() else {
        return Ok((lhs, rhs));
    };
    if lhs_dt == rhs_dt {
        return Ok((lhs, rhs));
    }
    if lhs_dt == DataType::Null {
        let cast_lhs = wrap_key_cast(graph, lhs, rhs_field.data_type, lhs_field.name, origin)?;
        return Ok((cast_lhs, rhs));
    }
    if rhs_dt == DataType::Null {
        let cast_rhs = wrap_key_cast(graph, rhs, lhs_field.data_type, rhs_field.name, origin)?;
        return Ok((lhs, cast_rhs));
    }
    if let Some(common_dt) = common_in_subquery_type(&lhs_dt, &rhs_dt) {
        let common_id = graph.add_data_type(common_dt)?;
        let next_lhs = if lhs_field.data_type == common_id {
            lhs
        } else {
            wrap_key_cast(graph, lhs, common_id, lhs_field.name, origin)?
        };
        let next_rhs = if rhs_field.data_type == common_id {
            rhs
        } else {
            wrap_key_cast(graph, rhs, common_id, rhs_field.name, origin)?
        };
        return Ok((next_lhs, next_rhs));
    }
    Err(PlanError::TypeMismatch { origin })
}

fn wrap_key_cast(
    graph: &mut PlanGraph,
    expr: ExpressionId,
    target_type: DataTypeId,
    name: SymbolId,
    origin: Origin,
) -> PlanResult<ExpressionId> {
    graph.add_expression(Expression {
        kind: ExpressionKind::Cast(CastExpression {
            expression: expr,
            target_type,
            naming: CastNaming::Cast,
            is_try: false,
        }),
        field: Deferred::Ready(Field::new(name, target_type, true)),
        properties: Deferred::Ready(ExpressionProperties::pure_total()),
        origin,
    })
}

fn common_in_subquery_type(left: &DataType, right: &DataType) -> Option<DataType> {
    match (left, right) {
        (DataType::Int8 | DataType::Int16 | DataType::Int32 | DataType::Int64, DataType::Int64)
        | (DataType::Int64, DataType::Int8 | DataType::Int16 | DataType::Int32) => {
            Some(DataType::Int64)
        }
        (DataType::Int8 | DataType::Int16 | DataType::Int32, DataType::Int32)
        | (DataType::Int32, DataType::Int8 | DataType::Int16) => Some(DataType::Int32),
        (DataType::Int8 | DataType::Int16, DataType::Int16) | (DataType::Int16, DataType::Int8) => {
            Some(DataType::Int16)
        }
        (
            DataType::Float32
            | DataType::Float64
            | DataType::Int8
            | DataType::Int16
            | DataType::Int32
            | DataType::Int64,
            DataType::Float64,
        )
        | (
            DataType::Float64,
            DataType::Float32
            | DataType::Int8
            | DataType::Int16
            | DataType::Int32
            | DataType::Int64,
        ) => Some(DataType::Float64),
        (DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View, DataType::Utf8)
        | (DataType::Utf8, DataType::LargeUtf8 | DataType::Utf8View) => Some(DataType::Utf8),
        _ => None,
    }
}

fn rebuild_agg_wrapper_with_corr(
    graph: &mut PlanGraph,
    mut agg: Aggregate,
    mut agg_schema: RelationSchema,
    rebuilt: RelationId,
    current_schema: &RelationSchema,
    inner_corr_attrs: &[AttributeId],
    w_origin: Origin,
) -> PlanResult<(RelationId, RelationSchema)> {
    agg.input = rebuilt;
    add_corr_attrs_to_agg(
        graph,
        &mut agg,
        &mut agg_schema,
        current_schema,
        inner_corr_attrs,
        w_origin,
    )?;
    let rel_id = graph.add_relation_detached(Relation {
        kind: RelationKind::Aggregate(agg),
        schema: Deferred::Ready(agg_schema.clone()),
        origin: w_origin,
    })?;
    Ok((rel_id, agg_schema))
}

fn agg_grouping_set_clone(graph: &PlanGraph, id: ExpressionId) -> Option<GroupingSetExpr> {
    match graph.expression(id) {
        Some(e) => match &e.kind {
            ExpressionKind::GroupingSet(gs) => Some(gs.clone()),
            _ => None,
        },
        None => None,
    }
}

fn agg_exprs_equal(graph: &PlanGraph, left: ExpressionId, right: ExpressionId) -> bool {
    if left == right {
        return true;
    }
    let mut stack = Vec::new();
    stack.push((left, right));
    let mut steps = 0usize;
    while let Some((a_id, b_id)) = stack.pop() {
        if a_id == b_id {
            continue;
        }
        if steps >= 64 {
            return false;
        }
        steps += 1;
        let (Some(a), Some(b)) = (graph.expression(a_id), graph.expression(b_id)) else {
            return false;
        };
        match (&a.kind, &b.kind) {
            (ExpressionKind::Column(ca), ExpressionKind::Column(cb)) => {
                if ca != cb {
                    return false;
                }
            }
            (ExpressionKind::Literal(la), ExpressionKind::Literal(lb)) => {
                if la.data_type != lb.data_type {
                    return false;
                }
                match (la.value, lb.value) {
                    (None, None) => {}
                    (Some(va), Some(vb)) => {
                        if graph.value(va) != graph.value(vb) {
                            return false;
                        }
                    }
                    _ => return false,
                }
            }
            (ExpressionKind::Cast(ca), ExpressionKind::Cast(cb)) => {
                if ca.target_type != cb.target_type || ca.is_try != cb.is_try {
                    return false;
                }
                stack.push((ca.expression, cb.expression));
            }
            (
                ExpressionKind::Unary {
                    operator: oa,
                    expression: ea,
                },
                ExpressionKind::Unary {
                    operator: ob,
                    expression: eb,
                },
            ) => {
                if oa != ob {
                    return false;
                }
                stack.push((*ea, *eb));
            }
            (
                ExpressionKind::Binary {
                    operator: oa,
                    left: la,
                    right: ra,
                },
                ExpressionKind::Binary {
                    operator: ob,
                    left: lb,
                    right: rb,
                },
            ) => {
                if oa != ob {
                    return false;
                }
                stack.push((*ra, *rb));
                stack.push((*la, *lb));
            }
            _ => return false,
        }
    }
    true
}

fn agg_grouping_contains_expr(
    graph: &PlanGraph,
    existing: &[(ExpressionId, bool)],
    target: ExpressionId,
) -> bool {
    let mut i = 0usize;
    while i < existing.len() {
        if agg_exprs_equal(graph, existing[i].0, target) {
            return true;
        }
        i += 1;
    }
    false
}

fn append_agg_grouping_set_exprs(
    graph: &PlanGraph,
    gs: &GroupingSetExpr,
    out: &mut Vec<(ExpressionId, bool)>,
) {
    match gs {
        GroupingSetExpr::Rollup(items) | GroupingSetExpr::Cube(items) => {
            let mut j = 0usize;
            while j < items.len() {
                out.push((items[j], true));
                j += 1;
            }
        }
        GroupingSetExpr::GroupingSets(sets) => {
            let mut s = 0usize;
            while s < sets.len() {
                let set = sets[s].as_slice();
                let mut j = 0usize;
                while j < set.len() {
                    let candidate = set[j];
                    if !agg_grouping_contains_expr(graph, out.as_slice(), candidate) {
                        out.push((candidate, true));
                    }
                    j += 1;
                }
                s += 1;
            }
        }
    }
}

fn flatten_agg_grouping(graph: &PlanGraph, grouping: &[ExpressionId]) -> Vec<(ExpressionId, bool)> {
    let mut out: Vec<(ExpressionId, bool)> = Vec::new();
    let mut i = 0usize;
    while i < grouping.len() {
        let g = grouping[i];
        match agg_grouping_set_clone(graph, g) {
            Some(gs) => {
                append_agg_grouping_set_exprs(graph, &gs, &mut out);
            }
            None => {
                out.push((g, false));
            }
        }
        i += 1;
    }
    out
}

fn collect_missing_corr_attrs(
    agg_schema: &RelationSchema,
    current_schema: &RelationSchema,
    inner_corr_attrs: &[AttributeId],
) -> Vec<Attribute> {
    let mut to_add: Vec<Attribute> = Vec::new();
    let mut i = 0usize;
    while i < inner_corr_attrs.len() {
        let attr_id = inner_corr_attrs[i];
        if agg_schema.find_attribute(attr_id).is_none()
            && let Some(src_attr) = current_schema.find_attribute(attr_id).cloned()
        {
            to_add.push(src_attr);
        }
        i += 1;
    }
    to_add
}

fn build_existing_grouping_prefix_attrs(
    graph: &mut PlanGraph,
    existing_flat: &[(ExpressionId, bool)],
) -> PlanResult<Vec<Attribute>> {
    let mut prefix_attrs: Vec<Attribute> = Vec::with_capacity(existing_flat.len());
    let mut i = 0usize;
    while i < existing_flat.len() {
        let (expr_id, force_nullable) = existing_flat[i];
        let field = match graph.expression_field(expr_id).cloned() {
            Some(mut f) => {
                if force_nullable {
                    f.nullable = true;
                }
                f
            }
            None => {
                let sym = graph.intern_symbol("__grouping_key")?;
                let dt = graph.add_data_type(DataType::Null)?;
                Field::new(sym, dt, true)
            }
        };
        let fresh_id = graph.allocate_attribute_id()?;
        prefix_attrs.push(Attribute {
            id: fresh_id,
            field,
        });
        i += 1;
    }
    Ok(prefix_attrs)
}

fn append_attrs_to_vec(dst: &mut Vec<Attribute>, src: &[Attribute]) {
    let mut i = 0usize;
    while i < src.len() {
        dst.push(src[i].clone());
        i += 1;
    }
}

fn prepend_corr_attrs_into_agg(
    graph: &mut PlanGraph,
    agg: &mut Aggregate,
    agg_schema: &mut RelationSchema,
    to_add: &[Attribute],
    w_origin: Origin,
) -> PlanResult<()> {
    // Prepend correlated grouping keys at slot 0 so their grouping-set mask bit is always 0
    // in the most significant position, preserving 0-arg `grouping_id()` bit values and keeping
    // `agg_schema.attributes` aligned with `flatten_agg_grouping`.
    let mut idx = to_add.len();
    while idx > 0 {
        idx -= 1;
        let src_attr = to_add[idx].clone();
        let col_expr = graph.add_expression(Expression {
            kind: ExpressionKind::Column(ColumnReference::Resolved(src_attr.id)),
            field: Deferred::Ready(src_attr.field.clone()),
            properties: Deferred::Ready(ExpressionProperties::pure_total()),
            origin: w_origin,
        })?;
        agg.grouping.insert(0, col_expr);
        agg_schema.attributes.insert(0, src_attr);
    }
    Ok(())
}

fn add_corr_attrs_to_agg(
    graph: &mut PlanGraph,
    agg: &mut Aggregate,
    agg_schema: &mut RelationSchema,
    current_schema: &RelationSchema,
    inner_corr_attrs: &[AttributeId],
    w_origin: Origin,
) -> PlanResult<()> {
    let to_add = collect_missing_corr_attrs(agg_schema, current_schema, inner_corr_attrs);
    if !to_add.is_empty() {
        if !agg.with_grouping_expressions {
            let existing_flat = flatten_agg_grouping(graph, agg.grouping.as_slice());
            let mut prefix_attrs =
                build_existing_grouping_prefix_attrs(graph, existing_flat.as_slice())?;
            append_attrs_to_vec(&mut prefix_attrs, agg_schema.attributes.as_slice());
            agg_schema.attributes = prefix_attrs;
            agg.with_grouping_expressions = true;
        }
        prepend_corr_attrs_into_agg(graph, agg, agg_schema, to_add.as_slice(), w_origin)?;
    }
    Ok(())
}

fn rebuild_proj_wrapper_with_corr(
    graph: &mut PlanGraph,
    mut proj: Project,
    mut proj_schema: RelationSchema,
    rebuilt: RelationId,
    current_schema: &RelationSchema,
    inner_corr_attrs: &[AttributeId],
    w_origin: Origin,
) -> PlanResult<(RelationId, RelationSchema)> {
    proj.input = rebuilt;
    add_corr_attrs_to_proj(
        graph,
        &mut proj,
        &mut proj_schema,
        current_schema,
        inner_corr_attrs,
        w_origin,
    )?;
    let rel_id = graph.add_relation_detached(Relation {
        kind: RelationKind::Project(proj),
        schema: Deferred::Ready(proj_schema.clone()),
        origin: w_origin,
    })?;
    Ok((rel_id, proj_schema))
}

fn add_corr_attrs_to_proj(
    graph: &mut PlanGraph,
    proj: &mut Project,
    proj_schema: &mut RelationSchema,
    current_schema: &RelationSchema,
    inner_corr_attrs: &[AttributeId],
    w_origin: Origin,
) -> PlanResult<()> {
    for &attr_id in inner_corr_attrs {
        if proj_schema.find_attribute(attr_id).is_none()
            && let Some(src_attr) = current_schema.find_attribute(attr_id).cloned()
        {
            let col_expr = graph.add_expression(Expression {
                kind: ExpressionKind::Column(ColumnReference::Resolved(src_attr.id)),
                field: Deferred::Ready(src_attr.field.clone()),
                properties: Deferred::Ready(ExpressionProperties::pure_total()),
                origin: w_origin,
            })?;
            proj.items.push(SelectItem::Expression {
                expression: col_expr,
                alias: Some(src_attr.field.name),
                metadata: None,
            });
            proj_schema.attributes.push(src_attr);
        }
    }
    Ok(())
}

fn collect_window_corr_exprs(
    graph: &mut PlanGraph,
    current_schema: &RelationSchema,
    inner_corr_attrs: &[AttributeId],
    w_origin: Origin,
) -> PlanResult<Vec<ExpressionId>> {
    let mut extra_partition_exprs = Vec::new();
    for &attr_id in inner_corr_attrs {
        if let Some(src_attr) = current_schema.find_attribute(attr_id).cloned() {
            let col_expr = graph.add_expression(Expression {
                kind: ExpressionKind::Column(ColumnReference::Resolved(src_attr.id)),
                field: Deferred::Ready(src_attr.field),
                properties: Deferred::Ready(ExpressionProperties::pure_total()),
                origin: w_origin,
            })?;
            extra_partition_exprs.push(col_expr);
        }
    }
    Ok(extra_partition_exprs)
}

fn rewrite_window_items_with_corr(
    graph: &mut PlanGraph,
    items: Vec<WindowItem>,
    extra_partition_exprs: &[ExpressionId],
) -> PlanResult<Vec<WindowItem>> {
    let mut new_items = Vec::with_capacity(items.len());
    for item in items {
        let new_expr = prepend_window_partitions(graph, item.expression, extra_partition_exprs)?;
        new_items.push(WindowItem {
            expression: new_expr,
            alias: item.alias,
        });
    }
    Ok(new_items)
}

fn rebuild_window_wrapper_with_corr(
    graph: &mut PlanGraph,
    mut win: WindowRelation,
    win_schema: RelationSchema,
    rebuilt: RelationId,
    current_schema: &RelationSchema,
    inner_corr_attrs: &[AttributeId],
    w_origin: Origin,
) -> PlanResult<(RelationId, RelationSchema)> {
    let extra_partition_exprs =
        collect_window_corr_exprs(graph, current_schema, inner_corr_attrs, w_origin)?;
    let new_items = rewrite_window_items_with_corr(graph, win.items, &extra_partition_exprs)?;
    win.input = rebuilt;
    win.items = new_items;
    let win_item_count = win.items.len();
    let old_total = win_schema.attributes.len();
    #[expect(clippy::implicit_saturating_sub)]
    let tail_start = if old_total >= win_item_count {
        old_total - win_item_count
    } else {
        0
    };
    let mut next_attrs = current_schema.attributes.clone();
    let mut i = tail_start;
    while i < old_total {
        next_attrs.push(win_schema.attributes[i].clone());
        i += 1;
    }
    let next_schema = RelationSchema::new(next_attrs);
    let rel_id = graph.add_relation_detached(Relation {
        kind: RelationKind::Window(win),
        schema: Deferred::Ready(next_schema.clone()),
        origin: w_origin,
    })?;
    Ok((rel_id, next_schema))
}

fn prepend_window_partitions(
    graph: &mut PlanGraph,
    expr_id: ExpressionId,
    extra: &[ExpressionId],
) -> PlanResult<ExpressionId> {
    if extra.is_empty() {
        return Ok(expr_id);
    }
    let Some(expr) = graph.expression(expr_id).cloned() else {
        return Ok(expr_id);
    };
    let ExpressionKind::Window(win) = expr.kind else {
        return Ok(expr_id);
    };
    let WindowSpec::Inline {
        cluster_by,
        partition_by,
        order_by,
        frame,
    } = win.spec
    else {
        return Ok(expr_id);
    };
    let mut new_part = Vec::with_capacity(extra.len() + partition_by.len());
    for &e in extra {
        new_part.push(e);
    }
    for e in partition_by {
        new_part.push(e);
    }
    graph.add_expression(Expression {
        kind: ExpressionKind::Window(WindowExpression {
            function: win.function,
            spec: WindowSpec::Inline {
                cluster_by,
                partition_by: new_part,
                order_by,
                frame,
            },
        }),
        field: expr.field,
        properties: expr.properties,
        origin: expr.origin,
    })
}

fn rebuild_outer_filter_wrappers(
    graph: &mut PlanGraph,
    mut wrappers: Vec<OuterFilterWrapper>,
    mut rebuilt: RelationId,
    mut current_schema: RelationSchema,
    inner_corr_attrs: &[AttributeId],
) -> PlanResult<RelationId> {
    while let Some(wrapper) = wrappers.pop() {
        let (next_rel, next_schema) = match wrapper {
            OuterFilterWrapper::Aggregate(agg, agg_schema, w_origin) => {
                rebuild_agg_wrapper_with_corr(
                    graph,
                    agg,
                    agg_schema,
                    rebuilt,
                    &current_schema,
                    inner_corr_attrs,
                    w_origin,
                )?
            }
            OuterFilterWrapper::Project(proj, proj_schema, w_origin) => {
                rebuild_proj_wrapper_with_corr(
                    graph,
                    proj,
                    proj_schema,
                    rebuilt,
                    &current_schema,
                    inner_corr_attrs,
                    w_origin,
                )?
            }
            OuterFilterWrapper::SubqueryAlias(mut alias, _alias_schema, w_origin) => {
                alias.input = rebuilt;
                let rel_id = graph.add_relation_detached(Relation {
                    kind: RelationKind::SubqueryAlias(alias),
                    schema: Deferred::Ready(current_schema.clone()),
                    origin: w_origin,
                })?;
                (rel_id, current_schema)
            }
            OuterFilterWrapper::Distinct(mut distinct, _dist_schema, w_origin) => {
                distinct.input = rebuilt;
                let rel_id = graph.add_relation_detached(Relation {
                    kind: RelationKind::Distinct(distinct),
                    schema: Deferred::Ready(current_schema.clone()),
                    origin: w_origin,
                })?;
                (rel_id, current_schema)
            }
            OuterFilterWrapper::NonCorrFilter(mut filter, _filter_schema, w_origin) => {
                filter.input = rebuilt;
                let rel_id = graph.add_relation_detached(Relation {
                    kind: RelationKind::Filter(filter),
                    schema: Deferred::Ready(current_schema.clone()),
                    origin: w_origin,
                })?;
                (rel_id, current_schema)
            }
            OuterFilterWrapper::JoinLeft(mut join, _join_schema, w_origin) => {
                join.left = rebuilt;
                let right_schema = graph.require_relation_schema(join.right, w_origin)?.clone();
                let next_schema = build_join_schema(join.kind, &current_schema, &right_schema);
                let rel_id = graph.add_relation_detached(Relation {
                    kind: RelationKind::Join(join),
                    schema: Deferred::Ready(next_schema.clone()),
                    origin: w_origin,
                })?;
                (rel_id, next_schema)
            }
            OuterFilterWrapper::JoinRight(mut join, _join_schema, w_origin) => {
                join.right = rebuilt;
                let left_schema = graph.require_relation_schema(join.left, w_origin)?.clone();
                let next_schema = build_join_schema(join.kind, &left_schema, &current_schema);
                let rel_id = graph.add_relation_detached(Relation {
                    kind: RelationKind::Join(join),
                    schema: Deferred::Ready(next_schema.clone()),
                    origin: w_origin,
                })?;
                (rel_id, next_schema)
            }
            OuterFilterWrapper::Window(win, win_schema, w_origin) => {
                rebuild_window_wrapper_with_corr(
                    graph,
                    win,
                    win_schema,
                    rebuilt,
                    &current_schema,
                    inner_corr_attrs,
                    w_origin,
                )?
            }
            OuterFilterWrapper::Generate(mut gen_node, gen_schema, w_origin) => {
                gen_node.input = rebuilt;
                let tail_count = gen_node.column_names.len();
                let next_schema =
                    append_tail_schema_attrs(&current_schema, &gen_schema, tail_count);
                let rel_id = graph.add_relation_detached(Relation {
                    kind: RelationKind::Generate(gen_node),
                    schema: Deferred::Ready(next_schema.clone()),
                    origin: w_origin,
                })?;
                (rel_id, next_schema)
            }
            OuterFilterWrapper::Sort(mut sort, _sort_schema, w_origin) => {
                sort.input = rebuilt;
                let rel_id = graph.add_relation_detached(Relation {
                    kind: RelationKind::Sort(sort),
                    schema: Deferred::Ready(current_schema.clone()),
                    origin: w_origin,
                })?;
                (rel_id, current_schema)
            }
            OuterFilterWrapper::Repartition(mut rep, _rep_schema, w_origin) => {
                rep.input = rebuilt;
                let rel_id = graph.add_relation_detached(Relation {
                    kind: RelationKind::Repartition(rep),
                    schema: Deferred::Ready(current_schema.clone()),
                    origin: w_origin,
                })?;
                (rel_id, current_schema)
            }
            OuterFilterWrapper::MonotonicId(mut mono, mono_schema, w_origin) => {
                mono.input = rebuilt;
                let next_schema = append_tail_schema_attrs(&current_schema, &mono_schema, 1);
                let rel_id = graph.add_relation_detached(Relation {
                    kind: RelationKind::MonotonicId(mono),
                    schema: Deferred::Ready(next_schema.clone()),
                    origin: w_origin,
                })?;
                (rel_id, next_schema)
            }
            OuterFilterWrapper::SparkPartitionId(mut sp, sp_schema, w_origin) => {
                sp.input = rebuilt;
                let next_schema = append_tail_schema_attrs(&current_schema, &sp_schema, 1);
                let rel_id = graph.add_relation_detached(Relation {
                    kind: RelationKind::SparkPartitionId(sp),
                    schema: Deferred::Ready(next_schema.clone()),
                    origin: w_origin,
                })?;
                (rel_id, next_schema)
            }
            OuterFilterWrapper::SeededRandom(mut sr, sr_schema, w_origin) => {
                sr.input = rebuilt;
                let next_schema = append_tail_schema_attrs(&current_schema, &sr_schema, 1);
                let rel_id = graph.add_relation_detached(Relation {
                    kind: RelationKind::SeededRandom(sr),
                    schema: Deferred::Ready(next_schema.clone()),
                    origin: w_origin,
                })?;
                (rel_id, next_schema)
            }
        };
        rebuilt = next_rel;
        current_schema = next_schema;
    }
    Ok(rebuilt)
}

fn append_tail_schema_attrs(
    current_schema: &RelationSchema,
    old_schema: &RelationSchema,
    tail_count: usize,
) -> RelationSchema {
    let old_total = old_schema.attributes.len();
    #[expect(clippy::implicit_saturating_sub)]
    let tail_start = if old_total >= tail_count {
        old_total - tail_count
    } else {
        0
    };
    let mut attrs = current_schema.attributes.clone();
    let mut i = tail_start;
    while i < old_total {
        attrs.push(old_schema.attributes[i].clone());
        i += 1;
    }
    RelationSchema::new(attrs)
}

/// Strips all `OuterReference` predicates from a subquery relation (looping up to 8 passes
/// across stacked filters, joins with correlations on one or both sides, aggregates, windows,
/// generators, and projections), promoting correlated non-column inner equality keys (such as
/// `Cast(i.k, Long) == outer`) into materialized grouping/partitioning columns when an
/// `Aggregate` or `Window` sits above the correlated filter.
fn strip_outer_filter(
    graph: &mut PlanGraph,
    subquery: RelationId,
    boolean_type: DataTypeId,
    and_name: SymbolId,
    origin: Origin,
) -> PlanResult<(RelationId, Option<ExpressionId>)> {
    let mut current = subquery;
    let mut combined_outer: Option<ExpressionId> = None;
    let mut pass = 0usize;
    while pass < 8 {
        pass += 1;
        let (next_rel, pass_outer) =
            strip_outer_filter_once(graph, current, boolean_type, and_name, origin)?;
        match pass_outer {
            Some(pred) => {
                current = next_rel;
                combined_outer = combine_optional_filters(
                    graph,
                    combined_outer,
                    Some(pred),
                    boolean_type,
                    and_name,
                    origin,
                )?;
            }
            None => {
                return Ok((current, combined_outer));
            }
        }
    }
    Ok((current, combined_outer))
}

fn strip_outer_filter_leaf(
    graph: &mut PlanGraph,
    subquery: RelationId,
    boolean_type: DataTypeId,
    and_name: SymbolId,
    origin: Origin,
) -> PlanResult<(RelationId, Option<ExpressionId>)> {
    let mut current = subquery;
    let mut combined_outer: Option<ExpressionId> = None;
    let mut pass = 0usize;
    while pass < 8 {
        pass += 1;
        let (next_rel, outer_opt) =
            strip_outer_filter_single_site(graph, current, boolean_type, and_name, origin)?;
        match outer_opt {
            Some(pred) => {
                current = next_rel;
                combined_outer = combine_optional_filters(
                    graph,
                    combined_outer,
                    Some(pred),
                    boolean_type,
                    and_name,
                    origin,
                )?;
            }
            None => {
                return Ok((current, combined_outer));
            }
        }
    }
    Ok((current, combined_outer))
}

#[expect(clippy::too_many_arguments)]
fn strip_found_join_cond_site(
    graph: &mut PlanGraph,
    subquery: RelationId,
    wrappers: Vec<OuterFilterWrapper>,
    mut join: Join,
    join_schema: RelationSchema,
    join_origin: Origin,
    boolean_type: DataTypeId,
    and_name: SymbolId,
    origin: Origin,
) -> PlanResult<(RelationId, Option<ExpressionId>)> {
    let Deferred::Ready(mut cond) = join.condition else {
        return Ok((subquery, None));
    };
    let Some(pred) = cond.filter else {
        return Ok((subquery, None));
    };
    let conjuncts = split_conjuncts(graph, pred)?;
    let mut inner = Vec::new();
    let mut outer = Vec::new();
    split_inner_outer_conjuncts(graph, conjuncts.as_slice(), &mut inner, &mut outer);
    if outer.is_empty() {
        return Ok((subquery, None));
    }
    cond.filter = combine_conjuncts(graph, inner.as_slice(), boolean_type, and_name, origin)?;
    join.condition = Deferred::Ready(cond);
    let inner_join = graph.add_relation_detached(Relation {
        kind: RelationKind::Join(join),
        schema: Deferred::Ready(join_schema.clone()),
        origin: join_origin,
    })?;
    rebuild_from_outer_conjuncts(
        graph,
        wrappers,
        inner_join,
        join_schema,
        outer.as_slice(),
        boolean_type,
        and_name,
        origin,
    )
}

fn strip_outer_filter_single_site(
    graph: &mut PlanGraph,
    subquery: RelationId,
    boolean_type: DataTypeId,
    and_name: SymbolId,
    origin: Origin,
) -> PlanResult<(RelationId, Option<ExpressionId>)> {
    let (wrappers, found_site) = unwrap_subquery_to_filter(graph, subquery, origin)?;
    let Some(site) = found_site else {
        return Ok((subquery, None));
    };
    match site {
        FoundCorrSite::Filter(filter, filter_schema, filter_origin) => strip_found_filter_site(
            graph,
            wrappers,
            filter,
            filter_schema,
            filter_origin,
            boolean_type,
            and_name,
            origin,
        ),
        FoundCorrSite::JoinCondition(join, join_schema, join_origin) => strip_found_join_cond_site(
            graph,
            subquery,
            wrappers,
            join,
            join_schema,
            join_origin,
            boolean_type,
            and_name,
            origin,
        ),
        FoundCorrSite::JoinBoth(_, _, _) => Ok((subquery, None)),
    }
}

fn strip_outer_filter_once(
    graph: &mut PlanGraph,
    subquery: RelationId,
    boolean_type: DataTypeId,
    and_name: SymbolId,
    origin: Origin,
) -> PlanResult<(RelationId, Option<ExpressionId>)> {
    let (wrappers, found_site) = unwrap_subquery_to_filter(graph, subquery, origin)?;
    let Some(site) = found_site else {
        return Ok((subquery, None));
    };
    match site {
        FoundCorrSite::Filter(filter, filter_schema, filter_origin) => strip_found_filter_site(
            graph,
            wrappers,
            filter,
            filter_schema,
            filter_origin,
            boolean_type,
            and_name,
            origin,
        ),
        FoundCorrSite::JoinCondition(join, join_schema, join_origin) => strip_found_join_cond_site(
            graph,
            subquery,
            wrappers,
            join,
            join_schema,
            join_origin,
            boolean_type,
            and_name,
            origin,
        ),
        FoundCorrSite::JoinBoth(mut join, _join_schema, join_origin) => {
            let (clean_left, left_outer) =
                strip_outer_filter_leaf(graph, join.left, boolean_type, and_name, origin)?;
            let (clean_right, right_outer) =
                strip_outer_filter_leaf(graph, join.right, boolean_type, and_name, origin)?;
            join.left = clean_left;
            join.right = clean_right;
            let left_schema = graph
                .require_relation_schema(clean_left, join_origin)?
                .clone();
            let right_schema = graph
                .require_relation_schema(clean_right, join_origin)?
                .clone();
            let next_join_schema = build_join_schema(join.kind, &left_schema, &right_schema);
            let inner_join = graph.add_relation_detached(Relation {
                kind: RelationKind::Join(join),
                schema: Deferred::Ready(next_join_schema.clone()),
                origin: join_origin,
            })?;
            let combined_outer = combine_optional_filters(
                graph,
                left_outer,
                right_outer,
                boolean_type,
                and_name,
                origin,
            )?;
            let Some(outer_pred) = combined_outer else {
                return Ok((subquery, None));
            };
            let inner_corr_attrs =
                collect_resolved_column_attrs_in_schema(graph, &[outer_pred], &next_join_schema);
            let rebuilt = rebuild_outer_filter_wrappers(
                graph,
                wrappers,
                inner_join,
                next_join_schema,
                inner_corr_attrs.as_slice(),
            )?;
            Ok((rebuilt, Some(outer_pred)))
        }
    }
}

fn split_inner_outer_conjuncts(
    graph: &PlanGraph,
    conjuncts: &[ExpressionId],
    inner: &mut Vec<ExpressionId>,
    outer: &mut Vec<ExpressionId>,
) {
    let mut i = 0usize;
    while i < conjuncts.len() {
        let c = conjuncts[i];
        if expression_has_outer_ref(graph, c) {
            outer.push(c);
        } else {
            inner.push(c);
        }
        i += 1;
    }
}

fn strip_found_filter_site(
    graph: &mut PlanGraph,
    wrappers: Vec<OuterFilterWrapper>,
    filter: Filter,
    filter_schema: RelationSchema,
    filter_origin: Origin,
    boolean_type: DataTypeId,
    and_name: SymbolId,
    origin: Origin,
) -> PlanResult<(RelationId, Option<ExpressionId>)> {
    let conjuncts = split_conjuncts(graph, filter.predicate)?;
    let mut inner = Vec::new();
    let mut outer = Vec::new();
    split_inner_outer_conjuncts(graph, conjuncts.as_slice(), &mut inner, &mut outer);
    if outer.is_empty() {
        return Ok((filter.input, None));
    }
    let inner_pred = combine_conjuncts(graph, inner.as_slice(), boolean_type, and_name, origin)?;
    let base_rel = match inner_pred {
        Some(pred) => graph.add_relation_detached(Relation {
            kind: RelationKind::Filter(Filter {
                input: filter.input,
                predicate: pred,
            }),
            schema: Deferred::Ready(filter_schema.clone()),
            origin: filter_origin,
        })?,
        None => filter.input,
    };
    rebuild_from_outer_conjuncts(
        graph,
        wrappers,
        base_rel,
        filter_schema,
        outer.as_slice(),
        boolean_type,
        and_name,
        origin,
    )
}

fn wrappers_have_agg_or_window(wrappers: &[OuterFilterWrapper]) -> bool {
    let mut i = 0usize;
    while i < wrappers.len() {
        if matches!(
            wrappers[i],
            OuterFilterWrapper::Aggregate(_, _, _) | OuterFilterWrapper::Window(_, _, _)
        ) {
            return true;
        }
        i += 1;
    }
    false
}

/// Checks if a correlated equality conjunct compares a non-column inner expression (such as
/// `Cast(i.k, Long)`) against an outer-only expression. If so, returns `(inner_expr, outer_expr,
/// operator, inner_on_left)`.
fn match_complex_inner_corr_eq(
    graph: &PlanGraph,
    conjunct: ExpressionId,
) -> Option<(ExpressionId, ExpressionId, BinaryOperator, bool)> {
    let expr = graph.expression(conjunct)?;
    let ExpressionKind::Binary {
        operator,
        left,
        right,
    } = expr.kind
    else {
        return None;
    };
    if !matches!(
        operator,
        BinaryOperator::Equal | BinaryOperator::IsNotDistinctFrom
    ) {
        return None;
    }
    let left_has_outer = expression_has_outer_ref(graph, left);
    let right_has_outer = expression_has_outer_ref(graph, right);
    if !left_has_outer && right_has_outer && !is_bare_resolved_column(graph, left) {
        Some((left, right, operator, true))
    } else if left_has_outer && !right_has_outer && !is_bare_resolved_column(graph, right) {
        Some((right, left, operator, false))
    } else {
        None
    }
}

fn is_bare_resolved_column(graph: &PlanGraph, id: ExpressionId) -> bool {
    match graph.expression(id) {
        Some(e) => matches!(e.kind, ExpressionKind::Column(ColumnReference::Resolved(_))),
        None => false,
    }
}

fn materialize_complex_corr_keys(
    graph: &mut PlanGraph,
    mut base_rel: RelationId,
    mut base_schema: RelationSchema,
    outer_conjuncts: &[ExpressionId],
    origin: Origin,
) -> PlanResult<(RelationId, RelationSchema, Vec<ExpressionId>)> {
    let mut extra_exprs: Vec<(ExpressionId, Attribute)> = Vec::new();
    let mut rewritten_conjuncts = Vec::with_capacity(outer_conjuncts.len());
    let mut i = 0usize;
    while i < outer_conjuncts.len() {
        let c = outer_conjuncts[i];
        if let Some((inner_expr, outer_expr, operator, inner_on_left)) =
            match_complex_inner_corr_eq(graph, c)
            && expr_uses_only_schema(graph, inner_expr, &base_schema)
            && let Some(inner_field) = graph.expression_field(inner_expr).cloned()
            && let Some(orig_expr) = graph.expression(c).cloned()
        {
            let attr_id = graph.allocate_attribute_id()?;
            let key_name = graph.intern_symbol("__sail_corr_key")?;
            let key_field = Field {
                name: key_name,
                data_type: inner_field.data_type,
                nullable: inner_field.nullable,
                metadata: inner_field.metadata,
            };
            let key_attr = Attribute {
                id: attr_id,
                field: key_field.clone(),
            };
            extra_exprs.push((inner_expr, key_attr));
            let key_col = graph.add_expression(Expression {
                kind: ExpressionKind::Column(ColumnReference::Resolved(attr_id)),
                field: Deferred::Ready(key_field),
                properties: Deferred::Ready(ExpressionProperties::pure_total()),
                origin,
            })?;
            let (new_left, new_right) = if inner_on_left {
                (key_col, outer_expr)
            } else {
                (outer_expr, key_col)
            };
            let new_eq = graph.add_expression(Expression {
                kind: ExpressionKind::Binary {
                    operator,
                    left: new_left,
                    right: new_right,
                },
                field: orig_expr.field,
                properties: orig_expr.properties,
                origin: orig_expr.origin,
            })?;
            rewritten_conjuncts.push(new_eq);
        } else {
            rewritten_conjuncts.push(c);
        }
        i += 1;
    }
    if !extra_exprs.is_empty() {
        let mut items = Vec::with_capacity(base_schema.attributes.len() + extra_exprs.len());
        let mut attrs = Vec::with_capacity(base_schema.attributes.len() + extra_exprs.len());
        append_passthrough_select_items(
            graph,
            base_schema.attributes.as_slice(),
            origin,
            &mut items,
            &mut attrs,
        )?;
        let mut k = 0usize;
        while k < extra_exprs.len() {
            let (expr_id, attr) = &extra_exprs[k];
            items.push(SelectItem::Expression {
                expression: *expr_id,
                alias: Some(attr.field.name),
                metadata: None,
            });
            attrs.push(attr.clone());
            k += 1;
        }
        base_schema = RelationSchema::new(attrs);
        base_rel = graph.add_relation_detached(Relation {
            kind: RelationKind::Project(Project {
                input: base_rel,
                items,
            }),
            schema: Deferred::Ready(base_schema.clone()),
            origin,
        })?;
    }
    Ok((base_rel, base_schema, rewritten_conjuncts))
}

fn rebuild_from_outer_conjuncts(
    graph: &mut PlanGraph,
    wrappers: Vec<OuterFilterWrapper>,
    base_rel: RelationId,
    base_schema: RelationSchema,
    outer: &[ExpressionId],
    boolean_type: DataTypeId,
    and_name: SymbolId,
    origin: Origin,
) -> PlanResult<(RelationId, Option<ExpressionId>)> {
    let (base_rel, base_schema, effective_outer) =
        if wrappers_have_agg_or_window(wrappers.as_slice()) {
            materialize_complex_corr_keys(graph, base_rel, base_schema, outer, origin)?
        } else {
            (base_rel, base_schema, outer.to_vec())
        };
    let inner_corr_attrs = collect_resolved_column_attrs(graph, effective_outer.as_slice());
    let converted_outer = convert_outer_refs_list(graph, effective_outer.as_slice())?;
    let outer_pred = combine_conjuncts(
        graph,
        converted_outer.as_slice(),
        boolean_type,
        and_name,
        origin,
    )?;
    let rebuilt = rebuild_outer_filter_wrappers(
        graph,
        wrappers,
        base_rel,
        base_schema,
        inner_corr_attrs.as_slice(),
    )?;
    Ok((rebuilt, outer_pred))
}

fn collect_resolved_column_attrs_in_schema(
    graph: &PlanGraph,
    roots: &[ExpressionId],
    schema: &RelationSchema,
) -> Vec<AttributeId> {
    let all = collect_resolved_column_attrs(graph, roots);
    let mut out = Vec::new();
    let mut i = 0usize;
    while i < all.len() {
        if schema.find_attribute(all[i]).is_some() {
            out.push(all[i]);
        }
        i += 1;
    }
    out
}

fn sort_orders_contain_subquery(graph: &PlanGraph, orders: &[SortOrderExpr]) -> bool {
    let mut i = 0usize;
    while i < orders.len() {
        if expressions_contain_subquery(graph, &[orders[i].expression]) {
            return true;
        }
        i += 1;
    }
    false
}

enum UnwrapJoinStep {
    Condition,
    Left,
    Right,
    Both,
    None,
}

fn classify_unwrap_join_step(graph: &PlanGraph, join: &Join) -> UnwrapJoinStep {
    if join_condition_has_outer_ref(graph, join) {
        match join.kind {
            JoinKind::Inner | JoinKind::Cross => return UnwrapJoinStep::Condition,
            _ => {}
        }
    }
    match classify_join_for_unwrap(graph, join) {
        JoinUnwrapDir::Left => UnwrapJoinStep::Left,
        JoinUnwrapDir::Right => UnwrapJoinStep::Right,
        JoinUnwrapDir::Both => UnwrapJoinStep::Both,
        JoinUnwrapDir::None => UnwrapJoinStep::None,
    }
}

fn join_condition_has_outer_ref(graph: &PlanGraph, join: &Join) -> bool {
    match &join.condition {
        Deferred::Ready(cond) => match cond.filter {
            Some(f) => expression_has_outer_ref(graph, f),
            None => false,
        },
        Deferred::Pending(_) => false,
    }
}

fn append_grouping_col_exprs(
    graph: &mut PlanGraph,
    attributes: &[Attribute],
    origin: Origin,
    grouping: &mut Vec<ExpressionId>,
    agg_attrs: &mut Vec<Attribute>,
) -> PlanResult<()> {
    for a in attributes {
        let col = graph.add_expression(Expression {
            kind: ExpressionKind::Column(ColumnReference::Resolved(a.id)),
            field: Deferred::Ready(a.field.clone()),
            properties: Deferred::Ready(ExpressionProperties::pure_total()),
            origin,
        })?;
        grouping.push(col);
        agg_attrs.push(a.clone());
    }
    Ok(())
}

fn strip_exists_top_limit_and_sort(
    graph: &PlanGraph,
    subquery: RelationId,
    _origin: Origin,
) -> PlanResult<(RelationId, u64, bool)> {
    let mut cur = subquery;
    let mut offset = 0u64;
    let mut zero_limit = false;
    let mut depth = 0usize;
    let mut keep_going = true;
    while depth < 8 && keep_going {
        depth += 1;
        match graph.relation(cur) {
            Some(rel) => match &rel.kind {
                RelationKind::Limit(limit) => {
                    if let Some(fetch) = limit.resolved_fetch
                        && fetch == 0
                    {
                        zero_limit = true;
                    }
                    if let Some(skip) = limit.resolved_skip {
                        offset = offset.saturating_add(skip);
                    }
                    cur = limit.input;
                }
                RelationKind::Sort(sort) => {
                    if let Some(fetch) = sort.fetch
                        && fetch == 0
                    {
                        zero_limit = true;
                    }
                    cur = sort.input;
                }
                RelationKind::SubqueryAlias(alias) => {
                    cur = alias.input;
                }
                _ => {
                    keep_going = false;
                }
            },
            None => {
                keep_going = false;
            }
        }
    }
    Ok((cur, offset, zero_limit))
}

#[expect(clippy::too_many_arguments)]
fn lower_exists_with_offset(
    graph: &mut PlanGraph,
    left: RelationId,
    left_schema: &RelationSchema,
    clean_sub: RelationId,
    sub_schema: &RelationSchema,
    equi_keys: Vec<JoinKeyPair>,
    residual_filter: Option<ExpressionId>,
    offset: u64,
    negated: bool,
    boolean_type: DataTypeId,
    origin: Origin,
) -> PlanResult<RelationId> {
    let int64_type = graph.add_data_type(DataType::Int64)?;
    let rid_name = graph.intern_symbol("__sail_exists_rid")?;
    let rid_attr_id = graph.allocate_attribute_id()?;
    let rid_attr = Attribute {
        id: rid_attr_id,
        field: Field::new(rid_name, int64_type, false),
    };
    let mut left_with_rid_attrs = left_schema.attributes.clone();
    left_with_rid_attrs.push(rid_attr.clone());
    let left_with_rid_schema = RelationSchema::new(left_with_rid_attrs);
    let left_with_rid = graph.add_relation_detached(Relation {
        kind: RelationKind::MonotonicId(MonotonicId {
            input: left,
            column_name: rid_name,
        }),
        schema: Deferred::Ready(left_with_rid_schema.clone()),
        origin,
    })?;

    // Append a non-null marker column to `clean_sub` so `count(hit)` counts matching right rows.
    let hit_name = graph.intern_symbol("__sail_exists_hit")?;
    let hit_attr_id = graph.allocate_attribute_id()?;
    let hit_attr = Attribute {
        id: hit_attr_id,
        field: Field::new(hit_name, boolean_type, false),
    };
    let true_val = graph.add_value(Value::Boolean(true))?;
    let true_lit = graph.add_expression(Expression {
        kind: ExpressionKind::Literal(TypedValue {
            data_type: boolean_type,
            value: Some(true_val),
        }),
        field: Deferred::Ready(Field::new(hit_name, boolean_type, false)),
        properties: Deferred::Ready(ExpressionProperties::pure_total()),
        origin,
    })?;
    let mut sub_proj_items = Vec::with_capacity(sub_schema.attributes.len() + 1);
    let mut sub_proj_attrs = Vec::with_capacity(sub_schema.attributes.len() + 1);
    append_passthrough_select_items(
        graph,
        sub_schema.attributes.as_slice(),
        origin,
        &mut sub_proj_items,
        &mut sub_proj_attrs,
    )?;
    sub_proj_items.push(SelectItem::Expression {
        expression: true_lit,
        alias: Some(hit_name),
        metadata: None,
    });
    sub_proj_attrs.push(hit_attr.clone());
    let sub_with_hit_schema = RelationSchema::new(sub_proj_attrs);
    let sub_with_hit = graph.add_relation_detached(Relation {
        kind: RelationKind::Project(Project {
            input: clean_sub,
            items: sub_proj_items,
        }),
        schema: Deferred::Ready(sub_with_hit_schema.clone()),
        origin,
    })?;

    let join_schema = build_join_schema(
        JoinKind::LeftOuter,
        &left_with_rid_schema,
        &sub_with_hit_schema,
    );
    let joined = graph.add_relation_detached(Relation {
        kind: RelationKind::Join(Join {
            left: left_with_rid,
            right: sub_with_hit,
            kind: JoinKind::LeftOuter,
            condition: Deferred::Ready(JoinCondition {
                equi_keys,
                filter: residual_filter,
                null_aware: false,
            }),
            join_data_type: None,
            strategy: Deferred::pending(),
        }),
        schema: Deferred::Ready(join_schema),
        origin,
    })?;

    // Group by all `left_with_rid` columns and compute `count(__sail_exists_hit)`.
    let mut grouping = Vec::with_capacity(left_with_rid_schema.attributes.len());
    let mut agg_attrs = Vec::with_capacity(left_with_rid_schema.attributes.len() + 1);
    append_grouping_col_exprs(
        graph,
        left_with_rid_schema.attributes.as_slice(),
        origin,
        &mut grouping,
        &mut agg_attrs,
    )?;

    let count_name = graph.intern_symbol("count")?;
    let count_prim = graph.intern_symbol("spark.agg.count")?;
    let count_fn_id = graph.resources_mut().add_function(FunctionDefinition {
        key: FunctionKey {
            name: count_name,
            version: 2,
        },
        primitive: FunctionPrimitiveKey {
            name: count_prim,
            version: 1,
        },
        kind: FunctionKind::Aggregate,
        options: FunctionOptions::pure_total(),
    })?;
    let hit_col = graph.add_expression(Expression {
        kind: ExpressionKind::Column(ColumnReference::Resolved(hit_attr.id)),
        field: Deferred::Ready(Field::new(hit_name, boolean_type, true)),
        properties: Deferred::Ready(ExpressionProperties::pure_total()),
        origin,
    })?;
    let cnt_name = graph.intern_symbol("__sail_exists_cnt")?;
    let cnt_site = graph.allocate_site_id()?;
    let count_call = graph.add_expression(Expression {
        kind: ExpressionKind::FunctionCall(FunctionCall {
            site: cnt_site,
            function: Deferred::Ready(count_fn_id),
            arguments: vec![CallArgument {
                name: None,
                expression: hit_col,
            }],
            is_distinct: false,
            ignore_nulls: None,
            filter: None,
            order_by: Vec::new(),
        }),
        field: Deferred::Ready(Field::new(cnt_name, int64_type, false)),
        properties: Deferred::Ready(ExpressionProperties::pure_total()),
        origin,
    })?;
    let cnt_attr_id = graph.allocate_attribute_id()?;
    let cnt_attr = Attribute {
        id: cnt_attr_id,
        field: Field::new(cnt_name, int64_type, false),
    };
    agg_attrs.push(cnt_attr.clone());
    let agg_schema = RelationSchema::new(agg_attrs);
    let agg_rel = graph.add_relation_detached(Relation {
        kind: RelationKind::Aggregate(Aggregate {
            input: joined,
            grouping,
            aggregates: vec![count_call],
            aggregate_aliases: vec![Some(cnt_name)],
            having: None,
            with_grouping_expressions: true,
            mode: AggregateMode::Single,
        }),
        schema: Deferred::Ready(agg_schema.clone()),
        origin,
    })?;

    let cnt_col = graph.add_expression(Expression {
        kind: ExpressionKind::Column(ColumnReference::Resolved(cnt_attr.id)),
        field: Deferred::Ready(cnt_attr.field),
        properties: Deferred::Ready(ExpressionProperties::pure_total()),
        origin,
    })?;
    let offset_i64 = if offset > (i64::MAX as u64) {
        i64::MAX
    } else {
        offset as i64
    };
    let offset_val = graph.add_value(Value::Int64(offset_i64))?;
    let offset_lit = graph.add_expression(Expression {
        kind: ExpressionKind::Literal(TypedValue {
            data_type: int64_type,
            value: Some(offset_val),
        }),
        field: Deferred::Ready(Field::new(cnt_name, int64_type, false)),
        properties: Deferred::Ready(ExpressionProperties::pure_total()),
        origin,
    })?;
    let cmp_op = if negated {
        BinaryOperator::LessThanOrEqual
    } else {
        BinaryOperator::GreaterThan
    };
    let cmp_pred = graph.add_expression(Expression {
        kind: ExpressionKind::Binary {
            operator: cmp_op,
            left: cnt_col,
            right: offset_lit,
        },
        field: Deferred::Ready(Field::new(cnt_name, boolean_type, false)),
        properties: Deferred::Ready(ExpressionProperties::pure_total()),
        origin,
    })?;
    let filtered = graph.add_relation_detached(Relation {
        kind: RelationKind::Filter(Filter {
            input: agg_rel,
            predicate: cmp_pred,
        }),
        schema: Deferred::Ready(agg_schema),
        origin,
    })?;

    // Project back to the exact original `left_schema`.
    let mut final_items = Vec::with_capacity(left_schema.attributes.len());
    let mut final_attrs = Vec::with_capacity(left_schema.attributes.len());
    append_passthrough_select_items(
        graph,
        left_schema.attributes.as_slice(),
        origin,
        &mut final_items,
        &mut final_attrs,
    )?;
    graph.add_relation_detached(Relation {
        kind: RelationKind::Project(Project {
            input: filtered,
            items: final_items,
        }),
        schema: Deferred::Ready(left_schema.clone()),
        origin,
    })
}

fn contains_attr_id(list: &[AttributeId], target: AttributeId) -> bool {
    let mut seen = false;
    for &existing in list {
        if existing == target {
            seen = true;
        }
    }
    seen
}

fn collect_resolved_column_attrs(graph: &PlanGraph, roots: &[ExpressionId]) -> Vec<AttributeId> {
    let mut out = Vec::new();
    let mut stack = roots.to_vec();
    while let Some(id) = stack.pop() {
        if let Some(expr) = graph.expression(id) {
            if let ExpressionKind::Column(ColumnReference::Resolved(attr_id)) = expr.kind
                && !contains_attr_id(out.as_slice(), attr_id)
            {
                out.push(attr_id);
            }
            expr.push_children(&mut stack);
        }
    }
    out
}

fn split_join_equi_keys(
    graph: &mut PlanGraph,
    filter: Option<ExpressionId>,
    left_schema: &RelationSchema,
    right_schema: &RelationSchema,
    boolean_type: DataTypeId,
    and_name: SymbolId,
    origin: Origin,
) -> PlanResult<(Vec<JoinKeyPair>, Option<ExpressionId>)> {
    let Some(pred) = filter else {
        return Ok((Vec::new(), None));
    };
    let conjuncts = split_conjuncts(graph, pred)?;
    let mut equi_keys = Vec::new();
    let mut residuals = Vec::new();
    for &c in &conjuncts {
        if let Some(pair) = try_extract_equi_pair(graph, c, left_schema, right_schema) {
            equi_keys.push(pair);
        } else {
            residuals.push(c);
        }
    }
    let residual_filter =
        combine_conjuncts(graph, residuals.as_slice(), boolean_type, and_name, origin)?;
    Ok((equi_keys, residual_filter))
}

fn try_extract_equi_pair(
    graph: &PlanGraph,
    expr_id: ExpressionId,
    left_schema: &RelationSchema,
    right_schema: &RelationSchema,
) -> Option<JoinKeyPair> {
    let expr = graph.expression(expr_id)?;
    let (null_safe, lhs, rhs) = match expr.kind {
        ExpressionKind::Binary {
            operator: BinaryOperator::Equal,
            left,
            right,
        } => (false, left, right),
        ExpressionKind::Binary {
            operator: BinaryOperator::IsNotDistinctFrom,
            left,
            right,
        } => (true, left, right),
        _ => return None,
    };
    let lhs_in_left = expr_uses_only_schema(graph, lhs, left_schema);
    let rhs_in_right = expr_uses_only_schema(graph, rhs, right_schema);
    if lhs_in_left && rhs_in_right {
        return Some(JoinKeyPair {
            left: lhs,
            right: rhs,
            null_safe,
        });
    }
    let lhs_in_right = expr_uses_only_schema(graph, lhs, right_schema);
    let rhs_in_left = expr_uses_only_schema(graph, rhs, left_schema);
    if lhs_in_right && rhs_in_left {
        return Some(JoinKeyPair {
            left: rhs,
            right: lhs,
            null_safe,
        });
    }
    None
}

fn expr_uses_only_schema(graph: &PlanGraph, root: ExpressionId, schema: &RelationSchema) -> bool {
    let mut stack = vec![root];
    let mut saw_col = false;
    while let Some(id) = stack.pop() {
        if let Some(expr) = graph.expression(id) {
            if let ExpressionKind::Column(ColumnReference::Resolved(attr_id)) = expr.kind {
                saw_col = true;
                if schema.find_attribute(attr_id).is_none() {
                    return false;
                }
            }
            expr.push_children(&mut stack);
        }
    }
    saw_col
}

fn expression_has_outer_ref(graph: &PlanGraph, root: ExpressionId) -> bool {
    let mut stack = vec![root];
    while let Some(id) = stack.pop() {
        if let Some(expr) = graph.expression(id) {
            if matches!(expr.kind, ExpressionKind::OuterReference { .. }) {
                return true;
            }
            expr.push_children(&mut stack);
        }
    }
    false
}

fn convert_outer_refs_list(
    graph: &mut PlanGraph,
    exprs: &[ExpressionId],
) -> PlanResult<Vec<ExpressionId>> {
    let mut out = Vec::with_capacity(exprs.len());
    for &id in exprs {
        out.push(convert_outer_refs(graph, id)?);
    }
    Ok(out)
}

fn convert_outer_refs(graph: &mut PlanGraph, root: ExpressionId) -> PlanResult<ExpressionId> {
    let mut rewriter = OuterRefToColumnRewriter;
    rewrite_expression(graph, root, false, &mut rewriter)
}

struct OuterRefToColumnRewriter;

impl ExpressionRewriter for OuterRefToColumnRewriter {
    fn rewrite(
        &mut self,
        graph: &mut PlanGraph,
        _id: ExpressionId,
        expression: Expression,
        mapped: &[Option<ExpressionId>],
    ) -> PlanResult<ExpressionId> {
        let origin = expression.origin;
        match expression.kind {
            ExpressionKind::OuterReference { attribute } => graph.add_expression(Expression {
                kind: ExpressionKind::Column(ColumnReference::Resolved(attribute)),
                field: expression.field,
                properties: expression.properties,
                origin,
            }),
            _ => rebuild_analyzed_expression(graph, expression, mapped),
        }
    }
}

fn combine_optional_filters(
    graph: &mut PlanGraph,
    a: Option<ExpressionId>,
    b: Option<ExpressionId>,
    boolean_type: DataTypeId,
    and_name: SymbolId,
    origin: Origin,
) -> PlanResult<Option<ExpressionId>> {
    match (a, b) {
        (None, None) => Ok(None),
        (Some(x), None) | (None, Some(x)) => Ok(Some(x)),
        (Some(x), Some(y)) => {
            let expr = graph.add_expression(Expression {
                kind: ExpressionKind::Binary {
                    operator: BinaryOperator::And,
                    left: x,
                    right: y,
                },
                field: Deferred::Ready(Field::new(and_name, boolean_type, true)),
                properties: Deferred::Ready(ExpressionProperties::pure_total()),
                origin,
            })?;
            Ok(Some(expr))
        }
    }
}

fn build_join_schema(
    kind: JoinKind,
    left: &RelationSchema,
    right: &RelationSchema,
) -> RelationSchema {
    match kind {
        JoinKind::LeftSemi | JoinKind::LeftAnti => left.clone(),
        JoinKind::RightSemi | JoinKind::RightAnti => right.clone(),
        _ => {
            let left_null = matches!(kind, JoinKind::RightOuter | JoinKind::FullOuter);
            let right_null = matches!(kind, JoinKind::LeftOuter | JoinKind::FullOuter);
            let mut attrs = Vec::with_capacity(left.attributes.len() + right.attributes.len());
            for a in &left.attributes {
                attrs.push(Attribute {
                    id: a.id,
                    field: Field {
                        name: a.field.name,
                        data_type: a.field.data_type,
                        nullable: a.field.nullable || left_null,
                        metadata: a.field.metadata.clone(),
                    },
                });
            }
            for a in &right.attributes {
                attrs.push(Attribute {
                    id: a.id,
                    field: Field {
                        name: a.field.name,
                        data_type: a.field.data_type,
                        nullable: a.field.nullable || right_null,
                        metadata: a.field.metadata.clone(),
                    },
                });
            }
            RelationSchema::new(attrs)
        }
    }
}

fn extract_boolean_literal(graph: &PlanGraph, expr_id: ExpressionId) -> Option<bool> {
    let expr = graph.expression(expr_id)?;
    let ExpressionKind::Literal(tv) = &expr.kind else {
        return None;
    };
    let val_id = tv.value?;
    let val = graph.value(val_id)?;
    match val {
        Value::Boolean(b) => Some(*b),
        _ => None,
    }
}

enum UnwrapInSubqueryStep {
    Found(ExpressionId, RelationId, bool),
    Continue(ExpressionId, bool),
    Stop,
}

fn is_boolean_data_type(graph: &PlanGraph, dt: DataTypeId) -> bool {
    matches!(graph.data_type(dt), Some(DataType::Boolean))
}

fn step_unwrap_boolean_in_subquery(
    graph: &PlanGraph,
    current: ExpressionId,
    flip: bool,
) -> UnwrapInSubqueryStep {
    let Some(expr) = graph.expression(current) else {
        return UnwrapInSubqueryStep::Stop;
    };
    let kind = expr.kind.clone();
    match kind {
        ExpressionKind::InSubquery {
            expression,
            subquery,
            negated,
        } => UnwrapInSubqueryStep::Found(expression, subquery, negated ^ flip),
        ExpressionKind::Alias(a) => UnwrapInSubqueryStep::Continue(a.expression, flip),
        ExpressionKind::Cast(c) => {
            if is_boolean_data_type(graph, c.target_type) {
                UnwrapInSubqueryStep::Continue(c.expression, flip)
            } else {
                UnwrapInSubqueryStep::Stop
            }
        }
        ExpressionKind::Unary {
            operator: UnaryOperator::Not,
            expression,
        } => UnwrapInSubqueryStep::Continue(expression, !flip),
        ExpressionKind::Binary {
            operator: BinaryOperator::Equal,
            left,
            right,
        } => {
            if let Some(b) = extract_boolean_literal(graph, right) {
                let next_flip = if !b { !flip } else { flip };
                UnwrapInSubqueryStep::Continue(left, next_flip)
            } else if let Some(b) = extract_boolean_literal(graph, left) {
                let next_flip = if !b { !flip } else { flip };
                UnwrapInSubqueryStep::Continue(right, next_flip)
            } else {
                UnwrapInSubqueryStep::Stop
            }
        }
        ExpressionKind::Binary {
            operator: BinaryOperator::NotEqual,
            left,
            right,
        } => {
            if let Some(b) = extract_boolean_literal(graph, right) {
                let next_flip = if b { !flip } else { flip };
                UnwrapInSubqueryStep::Continue(left, next_flip)
            } else if let Some(b) = extract_boolean_literal(graph, left) {
                let next_flip = if b { !flip } else { flip };
                UnwrapInSubqueryStep::Continue(right, next_flip)
            } else {
                UnwrapInSubqueryStep::Stop
            }
        }
        _ => UnwrapInSubqueryStep::Stop,
    }
}

fn unwrap_boolean_in_subquery_filter(
    graph: &PlanGraph,
    expr_id: ExpressionId,
) -> Option<(ExpressionId, RelationId, bool)> {
    let mut current = expr_id;
    let mut flip = false;
    let mut found = None;
    let mut steps = 0usize;
    let mut keep_going = true;
    while keep_going && steps < 32 {
        steps += 1;
        match step_unwrap_boolean_in_subquery(graph, current, flip) {
            UnwrapInSubqueryStep::Found(e, s, n) => {
                found = Some((e, s, n));
                keep_going = false;
            }
            UnwrapInSubqueryStep::Continue(next, next_flip) => {
                current = next;
                flip = next_flip;
            }
            UnwrapInSubqueryStep::Stop => {
                keep_going = false;
            }
        }
    }
    found
}
