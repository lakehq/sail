// SPDX-License-Identifier: Apache-2.0

use alloc::vec;
use alloc::vec::Vec;

use sail_plan_core::error::{PlanError, PlanResult};
use sail_plan_core::graph::{
    Aggregate, AggregateMode, Attribute, AttributeId, BinaryOperator, CallArgument, CaseExpression,
    CastExpression, CastNaming, ColumnReference, DataType, DataTypeId, Deferred, Distinct,
    Expression, ExpressionId, ExpressionKind, ExpressionProperties, ExternalFunctionBinding, Field,
    Filter, FunctionCall, Generate, GroupingSetExpr, Join, JoinCondition, JoinKeyPair, JoinKind,
    Limit, MonotonicId, Origin, PlanGraph, Project, Relation, RelationId, RelationKind,
    RelationSchema, Repartition, SeededRandom, SelectItem, Sort, SortOrderExpr, SparkPartitionId,
    SubqueryAlias, SymbolId, TimeUnit, TimestampZone, TypedValue, UnaryOperator, Value,
    WindowExpression, WindowItem, WindowRelation, WindowSpec,
};
use sail_plan_core::rewrite::{
    ExpressionRewriter, RelationRewriter, combine_conjuncts, require_mapped_relation,
    rewrite_expression, rewrite_relations, split_conjuncts,
};
use sail_plan_macro::rule;

use crate::logical::helpers::{rebuild_analyzed_expression, remap_relation_children};

/// Distinct system-namespace call shapes that `RewriteSubqueries` may introduce.
#[derive(Clone, Copy, PartialEq, Eq)]
#[cfg_attr(not(lean), derive(Debug))]
pub enum SubqueryPreparedCallKind {
    /// `count(Boolean)` aggregate for counting non-null marker rows.
    CountBoolean,
    /// `grouping_id()` aggregate for distinguishing empty grouping sets.
    GroupingId,
    /// `row_number()` window function for correlated `LIMIT`/`OFFSET` lowering.
    RowNumber,
}

/// Typed specification for one system-namespace call prepared before applying `RewriteSubqueries`.
#[derive(Clone)]
#[cfg_attr(not(lean), derive(Debug, PartialEq, Eq))]
pub struct PreparedSystemCallSpec {
    pub kind: SubqueryPreparedCallKind,
    pub name: alloc::string::String,
    pub argument_types: Vec<(DataType, bool)>,
    pub is_distinct: bool,
    pub is_window: bool,
    pub is_generator: bool,
    pub expected_return_type: DataType,
    pub expected_nullable: bool,
    pub origin: Origin,
}

/// Bound system-namespace call supplied to `RewriteSubqueries` after polymorphic binding.
#[derive(Clone)]
#[cfg_attr(not(lean), derive(Debug, PartialEq, Eq))]
pub struct PreparedSubqueryBinding {
    pub kind: SubqueryPreparedCallKind,
    pub binding: ExternalFunctionBinding,
    pub origin: Origin,
}

/// Bound system-namespace functions prepared before applying `RewriteSubqueries`.
#[derive(Clone, Default)]
#[cfg_attr(not(lean), derive(Debug, PartialEq, Eq))]
pub struct PreparedSubqueryFunctions {
    pub bindings: Vec<PreparedSubqueryBinding>,
}

impl PreparedSubqueryFunctions {
    fn find(&self, kind: SubqueryPreparedCallKind) -> Option<&PreparedSubqueryBinding> {
        let mut i = 0usize;
        while i < self.bindings.len() {
            if self.bindings[i].kind == kind {
                return Some(&self.bindings[i]);
            }
            i += 1;
        }
        None
    }
}

/// Inspects an analyzed `PlanGraph` and returns the deduplicated system-namespace calls that
/// `RewriteSubqueries` may introduce, preserving the triggering subquery or clause origin.
pub fn prepare_subquery_rewrite_calls(graph: &PlanGraph) -> Vec<PreparedSystemCallSpec> {
    let mut count_origin: Option<Origin> = None;
    let mut grouping_id_origin: Option<Origin> = None;
    let mut row_number_origin: Option<Origin> = None;

    let reachable = graph.reachable_relations();
    let mut subquery_roots: Vec<(RelationId, bool, Origin)> = Vec::new();
    for (i, relation) in graph.relations().iter().enumerate() {
        if i >= reachable.len() || !reachable[i] {
            continue;
        }
        if let RelationKind::LateralJoin(lateral) = &relation.kind {
            subquery_roots.push((lateral.right, false, relation.origin));
        }
        let mut exprs = Vec::new();
        relation.kind.push_root_expressions(&mut exprs);
        collect_subquery_roots_from_exprs(graph, exprs.as_slice(), &mut subquery_roots);
    }

    let rel_count = graph.relations().len();
    for (sub_root, is_exists, sub_origin) in subquery_roots {
        scan_subquery_root_for_prepared_calls(
            graph,
            rel_count,
            sub_root,
            is_exists,
            sub_origin,
            &mut count_origin,
            &mut grouping_id_origin,
            &mut row_number_origin,
        );
    }

    let mut specs = Vec::new();
    if let Some(origin) = count_origin {
        specs.push(PreparedSystemCallSpec {
            kind: SubqueryPreparedCallKind::CountBoolean,
            name: alloc::string::String::from("count"),
            argument_types: vec![(DataType::Boolean, true)],
            is_distinct: false,
            is_window: false,
            is_generator: false,
            expected_return_type: DataType::Int64,
            expected_nullable: false,
            origin,
        });
    }
    if let Some(origin) = grouping_id_origin {
        specs.push(PreparedSystemCallSpec {
            kind: SubqueryPreparedCallKind::GroupingId,
            name: alloc::string::String::from("grouping_id"),
            argument_types: Vec::new(),
            is_distinct: false,
            is_window: false,
            is_generator: false,
            expected_return_type: DataType::Int64,
            expected_nullable: false,
            origin,
        });
    }
    if let Some(origin) = row_number_origin {
        specs.push(PreparedSystemCallSpec {
            kind: SubqueryPreparedCallKind::RowNumber,
            name: alloc::string::String::from("row_number"),
            argument_types: Vec::new(),
            is_distinct: false,
            is_window: true,
            is_generator: false,
            expected_return_type: DataType::Int32,
            expected_nullable: false,
            origin,
        });
    }
    specs
}

fn merge_origin(existing: Option<Origin>, candidate: Option<Origin>) -> Option<Origin> {
    match existing {
        Some(o) => Some(o),
        None => candidate,
    }
}

fn is_mixed_grouping_set_hit(has_empty: bool, any_non_empty: bool, gs_width: usize) -> bool {
    if !has_empty {
        return false;
    }
    if !any_non_empty {
        return false;
    }
    if gs_width == 0 {
        return false;
    }
    gs_width <= 62
}

fn inspect_relation_for_prepared_calls(
    graph: &PlanGraph,
    rel_id: RelationId,
    is_exists: bool,
    sub_origin: Origin,
    stack: &mut Vec<RelationId>,
) -> (Option<Origin>, Option<Origin>, Option<Origin>) {
    let Some(rel) = graph.relation(rel_id) else {
        return (None, None, None);
    };
    let rel_origin = rel.origin;
    rel.kind.push_inputs(stack);
    match &rel.kind {
        RelationKind::Limit(limit) => {
            let resolved_skip_positive = match limit.resolved_skip {
                Some(s) => s > 0,
                None => false,
            };
            let has_skip = limit.skip.is_some() || resolved_skip_positive;
            let has_fetch = limit.fetch.is_some() || limit.resolved_fetch.is_some();
            let count_hit = if is_exists && has_skip {
                Some(sub_origin)
            } else {
                None
            };
            let rn_hit = if has_fetch || has_skip {
                Some(sub_origin)
            } else {
                None
            };
            (count_hit, None, rn_hit)
        }
        RelationKind::Sort(sort) => {
            let rn_hit = if sort.fetch.is_some() {
                Some(sub_origin)
            } else {
                None
            };
            (None, None, rn_hit)
        }
        RelationKind::Aggregate(agg) => {
            let (has_empty, any_non_empty, gs_width) =
                grouping_set_has_empty_and_non_empty(graph, agg.grouping.as_slice());
            if is_mixed_grouping_set_hit(has_empty, any_non_empty, gs_width) {
                (Some(rel_origin), Some(rel_origin), None)
            } else {
                (None, None, None)
            }
        }
        _ => (None, None, None),
    }
}

fn scan_subquery_root_for_prepared_calls(
    graph: &PlanGraph,
    rel_count: usize,
    sub_root: RelationId,
    is_exists: bool,
    sub_origin: Origin,
    count_origin: &mut Option<Origin>,
    grouping_id_origin: &mut Option<Origin>,
    row_number_origin: &mut Option<Origin>,
) {
    let mut visited = vec![false; rel_count];
    let mut stack = vec![sub_root];
    while let Some(rel_id) = stack.pop() {
        let idx = rel_id.0 as usize;
        if idx < visited.len() && !visited[idx] {
            visited[idx] = true;
            let (c_hit, g_hit, r_hit) = inspect_relation_for_prepared_calls(
                graph, rel_id, is_exists, sub_origin, &mut stack,
            );
            *count_origin = merge_origin(*count_origin, c_hit);
            *grouping_id_origin = merge_origin(*grouping_id_origin, g_hit);
            *row_number_origin = merge_origin(*row_number_origin, r_hit);
        }
    }
}

fn collect_subquery_roots_from_exprs(
    graph: &PlanGraph,
    roots: &[ExpressionId],
    out: &mut Vec<(RelationId, bool, Origin)>,
) {
    let mut stack = roots.to_vec();
    while let Some(id) = stack.pop() {
        let Some(expr) = graph.expression(id) else {
            continue;
        };
        match &expr.kind {
            ExpressionKind::Exists { subquery, .. } => {
                out.push((*subquery, true, expr.origin));
            }
            ExpressionKind::InSubquery {
                expression,
                subquery,
                ..
            } => {
                out.push((*subquery, false, expr.origin));
                stack.push(*expression);
            }
            ExpressionKind::ScalarSubquery { subquery } => {
                out.push((*subquery, false, expr.origin));
            }
            _ => expr.push_children(&mut stack),
        }
    }
}

/// Mandatory subquery rewriting rule lowering `Exists`, `InSubquery`, `ScalarSubquery`, and
/// `LateralJoin` into relational joins, establishing `Decorrelated` with all introduced
/// system-namespace calls bound up front.
#[rule(
    method = run,
    requires(Desugared, ColumnsResolved, FunctionsResolved, WellTyped),
    ensures(Desugared, ColumnsResolved, FunctionsResolved, WellTyped, Decorrelated),
    preserves(),
)]
pub struct RewriteSubqueries {
    pub prepared: PreparedSubqueryFunctions,
}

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
            prepared: self.prepared.clone(),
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
    prepared: PreparedSubqueryFunctions,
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
                if let Some(inlined) = try_lower_one_row_lateral_join(
                    graph,
                    left,
                    &left_schema,
                    right,
                    lateral.kind,
                    lateral.condition,
                    self.boolean_type,
                    self.and_name,
                    origin,
                )? {
                    return Ok(inlined);
                }
                if let Some(limited) = try_handle_lateral_join_top_limit(
                    graph,
                    left,
                    &left_schema,
                    right,
                    lateral.kind,
                    lateral.condition,
                    self.boolean_type,
                    self.and_name,
                    &self.prepared,
                    origin,
                )? {
                    return Ok(limited);
                }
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
                let simplified_pred = if expressions_contain_in_subquery(graph, &[filter.predicate])
                {
                    let pred = simplify_in_predicate_expr(
                        graph,
                        filter.predicate,
                        self.boolean_type,
                        origin,
                    )?;
                    push_not_into_in_subquery_expr(
                        graph,
                        pred,
                        self.boolean_type,
                        self.and_name,
                        origin,
                    )?
                } else {
                    filter.predicate
                };
                let conjuncts = split_conjuncts(graph, simplified_pred)?;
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
                let orig_input = require_mapped_relation(mapped, sort.input, origin)?;
                let orig_schema = graph.require_relation_schema(orig_input, origin)?.clone();
                let mut current = orig_input;
                if sort_orders_contain_subquery(graph, sort.order.as_slice()) {
                    let (next_in, new_order) = self
                        .lower_sort_orders_subqueries(graph, current, sort.order, mapped, origin)?;
                    current = next_in;
                    sort.order = new_order;
                }
                let cur_schema = graph.require_relation_schema(current, origin)?.clone();
                let added_cols = cur_schema.attributes.len() != orig_schema.attributes.len();
                sort.input = current;
                let sorted = graph.add_relation_detached(Relation {
                    kind: RelationKind::Sort(sort),
                    schema: Deferred::Ready(cur_schema),
                    origin,
                })?;
                if added_cols {
                    project_to_attributes(graph, sorted, orig_schema.attributes.as_slice(), origin)
                } else {
                    Ok(sorted)
                }
            }
            RelationKind::Window(win) => {
                self.lower_window_with_subqueries(graph, win, relation.schema, mapped, origin)
            }
            RelationKind::Join(join) => {
                if !join_condition_contains_subquery(graph, &join.condition) {
                    return remap_relation_children(
                        graph,
                        id,
                        Relation {
                            kind: RelationKind::Join(join),
                            schema: relation.schema,
                            origin,
                        },
                        mapped,
                    );
                }
                self.lower_join_with_subqueries(graph, join, relation.schema, mapped, origin)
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
        let expr = graph.require_expression(conjunct, origin)?;
        match classify_filter_conjunct(graph, &expr.kind, origin)? {
            FilterConjunctKind::Exists { subquery, negated } => {
                let subquery = remap_subquery_relation(mapped, subquery);
                self.lower_exists_subquery(graph, current, subquery, negated, origin)
            }
            FilterConjunctKind::InSubquery {
                expression,
                subquery,
                negated,
            } => {
                let subquery = remap_subquery_relation(mapped, subquery);
                self.lower_in_subquery(graph, current, expression, subquery, negated, origin)
            }
            FilterConjunctKind::Other => {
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
            return wrap_false_filter(graph, left, &left_schema, self.boolean_type, origin);
        }
        if is_guaranteed_single_row_aggregate(graph, stripped_sub) {
            let keep = (exists_offset == 0) != negated;
            if keep {
                return Ok(left);
            }
            return wrap_false_filter(graph, left, &left_schema, self.boolean_type, origin);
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
                &self.prepared,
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
        let orig_sub_schema = graph.require_relation_schema(subquery, origin)?.clone();
        let top = extract_top_limit_and_sort(graph, subquery);
        if let Some(handled) = try_handle_in_subquery_top_limit(
            graph,
            left,
            &left_schema,
            lhs_expr,
            &orig_sub_schema,
            &top,
            negated,
            self.boolean_type,
            self.and_name,
            &self.prepared,
            origin,
        )? {
            return Ok(handled);
        }
        let effective_sub = effective_subquery_after_top_sort(subquery, &top);
        let (clean_sub, corr_filter) = strip_outer_filter(
            graph,
            effective_sub,
            self.boolean_type,
            self.and_name,
            origin,
        )?;
        let sub_schema = graph.require_relation_schema(clean_sub, origin)?.clone();
        let (mut equi_keys, mut residual_filter) = split_join_equi_keys(
            graph,
            corr_filter,
            &left_schema,
            &sub_schema,
            self.boolean_type,
            self.and_name,
            origin,
        )?;
        let in_keys = build_in_subquery_key_pairs(graph, lhs_expr, &orig_sub_schema, origin)?;
        let use_multi_key_null_aware_filter = negated && in_keys.len() > 1;
        let null_aware = if use_multi_key_null_aware_filter {
            residual_filter = conjoin_pair_exprs(
                graph,
                residual_filter,
                in_keys.as_slice(),
                true,
                self.boolean_type,
                self.and_name,
                origin,
            )?;
            false
        } else {
            for pair in in_keys {
                equi_keys.push(pair);
            }
            negated
        };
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
                    null_aware,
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
        let (staged_input, staged_items) =
            stage_unconditional_seeded_randoms_in_items(graph, current, items, origin)?;
        current = staged_input;
        let mut out = Vec::with_capacity(staged_items.len());
        for item in staged_items {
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
            prepared: &self.prepared,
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
    prepared: &'a PreparedSubqueryFunctions,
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
                if let Some(inlined_expr) = try_lower_one_row_scalar_subquery(
                    graph,
                    &left_schema,
                    subquery,
                    orig_nullable,
                    origin,
                )? {
                    return Ok(inlined_expr);
                }
                if let Some((joined_rel, col_expr)) = try_lower_empty_grouping_set_scalar_subquery(
                    graph,
                    self.current,
                    &left_schema,
                    subquery,
                    self.boolean_type,
                    self.and_name,
                    orig_nullable,
                    self.prepared,
                    origin,
                )? {
                    self.current = joined_rel;
                    return Ok(col_expr);
                }
                let orig_sub_schema = graph.require_relation_schema(subquery, origin)?.clone();
                let Some(first_attr) = orig_sub_schema.attributes.first().cloned() else {
                    return Err(PlanError::InvalidProjection { origin });
                };
                let top = extract_top_limit_and_sort(graph, subquery);
                if let Some((next_current, col_expr)) = try_handle_scalar_subquery_top_limit(
                    graph,
                    self.current,
                    &left_schema,
                    &first_attr,
                    &top,
                    orig_nullable,
                    self.boolean_type,
                    self.and_name,
                    self.prepared,
                    origin,
                )? {
                    self.current = next_current;
                    return Ok(col_expr);
                }
                let effective_sub = effective_subquery_after_top_sort(subquery, &top);
                if let Some((next_current, col_expr)) = try_lower_inequality_scalar_aggregate(
                    graph,
                    self.current,
                    &left_schema,
                    effective_sub,
                    orig_nullable,
                    self.boolean_type,
                    self.and_name,
                    origin,
                )? {
                    self.current = next_current;
                    return Ok(col_expr);
                }
                let (clean_sub, corr_filter) = strip_outer_filter(
                    graph,
                    effective_sub,
                    self.boolean_type,
                    self.and_name,
                    origin,
                )?;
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
    let mut visited = vec![false; graph.relations().len()];
    let mut done = false;
    let mut is_count = false;
    while !done {
        let idx = cur.0 as usize;
        if idx >= visited.len() || visited[idx] {
            done = true;
        } else {
            visited[idx] = true;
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
        let (stripped_sub, exists_offset, zero_limit) =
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
        if is_guaranteed_single_row_aggregate(graph, stripped_sub) {
            let result_val = (exists_offset == 0) != negated;
            let val = graph.add_value(Value::Boolean(result_val))?;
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
        let (mut equi_keys, mut residual_filter) = split_join_equi_keys(
            graph,
            corr_filter,
            &left_schema,
            &sub_schema,
            self.boolean_type,
            self.and_name,
            origin,
        )?;
        let is_uncorrelated = equi_keys.is_empty() && residual_filter.is_none();
        if exists_offset > 0 && !is_uncorrelated {
            let (next_rel, flag_expr) = lower_value_exists_with_offset(
                graph,
                self.current,
                &left_schema,
                clean_sub,
                &sub_schema,
                equi_keys,
                residual_filter,
                exists_offset,
                negated,
                nullable,
                self.boolean_type,
                self.prepared,
                origin,
            )?;
            self.current = next_rel;
            return Ok(flag_expr);
        }
        let use_mark_join = residual_filter.is_some();
        let (dedup_sub, dedup_schema) = if !use_mark_join {
            if equi_keys.is_empty() {
                let resolved_skip = if exists_offset > 0 {
                    Some(exists_offset)
                } else {
                    None
                };
                let lim = graph.add_relation_detached(Relation {
                    kind: RelationKind::Limit(Limit {
                        input: clean_sub,
                        skip: None,
                        fetch: None,
                        resolved_skip,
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
            if !equi_keys.is_empty() {
                residual_filter = conjoin_pair_exprs(
                    graph,
                    residual_filter,
                    equi_keys.as_slice(),
                    false,
                    self.boolean_type,
                    self.and_name,
                    origin,
                )?;
                equi_keys = Vec::new();
            }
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
                    null_aware: use_mark_join,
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
        let orig_sub_schema = graph.require_relation_schema(subquery, origin)?.clone();
        let (clean_sub, corr_filter) =
            strip_outer_filter(graph, subquery, self.boolean_type, self.and_name, origin)?;
        let sub_schema = graph.require_relation_schema(clean_sub, origin)?.clone();
        let (mut equi_keys, mut residual_filter) = split_join_equi_keys(
            graph,
            corr_filter,
            &left_schema,
            &sub_schema,
            self.boolean_type,
            self.and_name,
            origin,
        )?;
        let in_keys = build_in_subquery_key_pairs(graph, lhs, &orig_sub_schema, origin)?;
        let use_multi_key_null_aware_filter = negated && in_keys.len() > 1;
        if use_multi_key_null_aware_filter {
            if !equi_keys.is_empty() {
                residual_filter = conjoin_pair_exprs(
                    graph,
                    residual_filter,
                    equi_keys.as_slice(),
                    false,
                    self.boolean_type,
                    self.and_name,
                    origin,
                )?;
                equi_keys = Vec::new();
            }
            residual_filter = conjoin_pair_exprs(
                graph,
                residual_filter,
                in_keys.as_slice(),
                true,
                self.boolean_type,
                self.and_name,
                origin,
            )?;
        } else {
            for pair in in_keys {
                equi_keys.push(pair);
            }
        }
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

struct RelationContainsOuterRefVisitor {
    found: bool,
}

impl sail_plan_core::rewrite::RelationVisitor for RelationContainsOuterRefVisitor {
    fn visit(
        &mut self,
        graph: &PlanGraph,
        _id: RelationId,
        rel: &Relation,
    ) -> PlanResult<sail_plan_core::rewrite::WalkControl> {
        if let RelationKind::Filter(filter) = &rel.kind
            && expression_has_outer_ref(graph, filter.predicate)
        {
            self.found = true;
            return Ok(sail_plan_core::rewrite::WalkControl::Stop);
        }
        if let RelationKind::Join(join) = &rel.kind
            && let Deferred::Ready(cond) = &join.condition
            && let Some(f) = cond.filter
            && expression_has_outer_ref(graph, f)
        {
            self.found = true;
            return Ok(sail_plan_core::rewrite::WalkControl::Stop);
        }
        Ok(sail_plan_core::rewrite::WalkControl::Continue)
    }
}

fn relation_contains_outer_ref(graph: &PlanGraph, root: RelationId) -> bool {
    let mut visitor = RelationContainsOuterRefVisitor { found: false };
    let _ = sail_plan_core::rewrite::walk_relations_unique(graph, &[root], &mut visitor);
    visitor.found
}

enum JoinUnwrapDir {
    Left,
    Right,
    Both,
    None,
}

enum FilterConjunctKind {
    Exists {
        subquery: RelationId,
        negated: bool,
    },
    InSubquery {
        expression: ExpressionId,
        subquery: RelationId,
        negated: bool,
    },
    Other,
}

fn classify_negated_filter_conjunct(kind: &ExpressionKind) -> FilterConjunctKind {
    match kind {
        ExpressionKind::Exists { subquery, negated } => FilterConjunctKind::Exists {
            subquery: *subquery,
            negated: !*negated,
        },
        ExpressionKind::InSubquery {
            expression,
            subquery,
            negated,
        } => FilterConjunctKind::InSubquery {
            expression: *expression,
            subquery: *subquery,
            negated: !*negated,
        },
        _ => FilterConjunctKind::Other,
    }
}

fn classify_filter_conjunct(
    graph: &PlanGraph,
    kind: &ExpressionKind,
    origin: Origin,
) -> PlanResult<FilterConjunctKind> {
    match kind {
        ExpressionKind::Exists { subquery, negated } => Ok(FilterConjunctKind::Exists {
            subquery: *subquery,
            negated: *negated,
        }),
        ExpressionKind::InSubquery {
            expression,
            subquery,
            negated,
        } => Ok(FilterConjunctKind::InSubquery {
            expression: *expression,
            subquery: *subquery,
            negated: *negated,
        }),
        ExpressionKind::Unary {
            operator: UnaryOperator::Not,
            expression: inner_id,
        } => {
            let inner = graph.require_expression(*inner_id, origin)?;
            Ok(classify_negated_filter_conjunct(&inner.kind))
        }
        _ => Ok(FilterConjunctKind::Other),
    }
}

fn classify_join_for_unwrap(graph: &PlanGraph, join: &Join) -> JoinUnwrapDir {
    let left_corr = relation_contains_outer_ref(graph, join.left);
    let right_corr = relation_contains_outer_ref(graph, join.right);
    match join.kind {
        JoinKind::Inner | JoinKind::Cross => {
            if left_corr && right_corr {
                JoinUnwrapDir::Both
            } else if left_corr {
                JoinUnwrapDir::Left
            } else if right_corr {
                JoinUnwrapDir::Right
            } else {
                JoinUnwrapDir::None
            }
        }
        JoinKind::LeftOuter | JoinKind::LeftSemi | JoinKind::LeftAnti => {
            if left_corr && !right_corr {
                JoinUnwrapDir::Left
            } else {
                JoinUnwrapDir::None
            }
        }
        JoinKind::RightOuter => {
            if right_corr && !left_corr {
                JoinUnwrapDir::Right
            } else {
                JoinUnwrapDir::None
            }
        }
        _ => JoinUnwrapDir::None,
    }
}

fn unwrap_subquery_to_filter(
    graph: &PlanGraph,
    subquery: RelationId,
    origin: Origin,
) -> PlanResult<UnwrappedSubqueryFilter> {
    let mut wrappers: Vec<OuterFilterWrapper> = Vec::new();
    let mut current = subquery;
    let mut visited = vec![false; graph.relations().len()];
    let mut found_site: Option<FoundCorrSite> = None;
    let mut keep_going = true;
    while keep_going {
        let idx = current.0 as usize;
        if idx >= visited.len() || visited[idx] {
            keep_going = false;
            continue;
        }
        visited[idx] = true;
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
    if data_type_contains_map(graph, lhs_field.data_type)
        || data_type_contains_map(graph, rhs_field.data_type)
    {
        return Err(PlanError::TypeMismatch { origin });
    }
    let Some(lhs_dt) = graph.data_type(lhs_field.data_type).cloned() else {
        return Ok((lhs, rhs));
    };
    let Some(rhs_dt) = graph.data_type(rhs_field.data_type).cloned() else {
        return Ok((lhs, rhs));
    };
    if lhs_dt == rhs_dt {
        return Ok((lhs, rhs));
    }
    let ansi_mode = graph.context().semantic.ansi_mode;
    if let Some(common_id) =
        common_in_subquery_type_id(graph, lhs_field.data_type, rhs_field.data_type, ansi_mode)?
    {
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

fn push_struct_field_types(fields: &[Field], stack: &mut Vec<DataTypeId>) {
    let mut i = 0usize;
    while i < fields.len() {
        stack.push(fields[i].data_type);
        i += 1;
    }
}

fn data_type_contains_map(graph: &PlanGraph, dt_id: DataTypeId) -> bool {
    let mut stack = vec![dt_id];
    let mut visited = vec![false; graph.data_types().len()];
    let mut found = false;
    while !found {
        match stack.pop() {
            Some(cur_id) => {
                let idx = cur_id.0 as usize;
                if idx >= visited.len() || visited[idx] {
                    continue;
                }
                visited[idx] = true;
                if let Some(dt) = graph.data_type(cur_id) {
                    match dt {
                        DataType::Map { .. } => {
                            found = true;
                        }
                        DataType::List { item }
                        | DataType::LargeList { item }
                        | DataType::FixedSizeList { item, .. } => {
                            stack.push(item.data_type);
                        }
                        DataType::Struct { fields } => {
                            push_struct_field_types(fields.as_slice(), &mut stack);
                        }
                        _ => {}
                    }
                }
            }
            None => {
                break;
            }
        }
    }
    found
}

fn common_in_subquery_scalar_type_id(
    graph: &mut PlanGraph,
    left_id: DataTypeId,
    right_id: DataTypeId,
    ansi_mode: bool,
) -> PlanResult<Option<DataTypeId>> {
    let Some(left) = graph.data_type(left_id).cloned() else {
        return Ok(None);
    };
    let Some(right) = graph.data_type(right_id).cloned() else {
        return Ok(None);
    };
    if left == right {
        return Ok(Some(left_id));
    }
    if left == DataType::Null {
        return Ok(Some(right_id));
    }
    if right == DataType::Null {
        return Ok(Some(left_id));
    }
    if let Some(common_dt) = common_in_subquery_scalar_type(&left, &right, ansi_mode) {
        let dt = graph.add_data_type(common_dt)?;
        Ok(Some(dt))
    } else {
        Ok(None)
    }
}

fn common_struct_fields_scalar(
    graph: &mut PlanGraph,
    left_fields: &[Field],
    right_fields: &[Field],
    ansi_mode: bool,
) -> PlanResult<Option<DataTypeId>> {
    if left_fields.len() != right_fields.len() {
        return Ok(None);
    }
    let mut out = Vec::with_capacity(left_fields.len());
    let mut i = 0usize;
    let mut ok = true;
    while i < left_fields.len() && ok {
        let lf = &left_fields[i];
        let rf = &right_fields[i];
        match common_in_subquery_scalar_type_id(graph, lf.data_type, rf.data_type, ansi_mode)? {
            Some(dt) => {
                out.push(Field {
                    name: lf.name,
                    data_type: dt,
                    nullable: lf.nullable || rf.nullable,
                    metadata: lf.metadata.clone(),
                });
            }
            None => {
                ok = false;
            }
        }
        i += 1;
    }
    if ok {
        let dt = graph.add_data_type(DataType::Struct { fields: out })?;
        Ok(Some(dt))
    } else {
        Ok(None)
    }
}

fn common_in_subquery_type_l2(
    graph: &mut PlanGraph,
    left_id: DataTypeId,
    right_id: DataTypeId,
    ansi_mode: bool,
) -> PlanResult<Option<DataTypeId>> {
    if let Some(scalar) = common_in_subquery_scalar_type_id(graph, left_id, right_id, ansi_mode)? {
        return Ok(Some(scalar));
    }
    let Some(left) = graph.data_type(left_id).cloned() else {
        return Ok(None);
    };
    let Some(right) = graph.data_type(right_id).cloned() else {
        return Ok(None);
    };
    if let Some(lf) = left.as_struct_fields() {
        let Some(rf) = right.as_struct_fields() else {
            return Ok(None);
        };
        return common_struct_fields_scalar(graph, lf, rf, ansi_mode);
    }
    if let Some(li) = left.as_list_item() {
        let Some(ri) = right.as_list_item() else {
            return Ok(None);
        };
        if let Some(elem_dt) =
            common_in_subquery_scalar_type_id(graph, li.data_type, ri.data_type, ansi_mode)?
        {
            let dt = graph.add_data_type(DataType::List {
                item: Field {
                    name: li.name,
                    data_type: elem_dt,
                    nullable: li.nullable || ri.nullable,
                    metadata: li.metadata.clone(),
                },
            })?;
            return Ok(Some(dt));
        }
        return Ok(None);
    }
    if let Some(li) = left.as_large_list_item() {
        let Some(ri) = right.as_large_list_item() else {
            return Ok(None);
        };
        if let Some(elem_dt) =
            common_in_subquery_scalar_type_id(graph, li.data_type, ri.data_type, ansi_mode)?
        {
            let dt = graph.add_data_type(DataType::LargeList {
                item: Field {
                    name: li.name,
                    data_type: elem_dt,
                    nullable: li.nullable || ri.nullable,
                    metadata: li.metadata.clone(),
                },
            })?;
            return Ok(Some(dt));
        }
        return Ok(None);
    }
    if let Some((li, ll)) = left.as_fixed_size_list() {
        let Some((ri, rl)) = right.as_fixed_size_list() else {
            return Ok(None);
        };
        if ll == rl
            && let Some(elem_dt) =
                common_in_subquery_scalar_type_id(graph, li.data_type, ri.data_type, ansi_mode)?
        {
            let dt = graph.add_data_type(DataType::FixedSizeList {
                item: Field {
                    name: li.name,
                    data_type: elem_dt,
                    nullable: li.nullable || ri.nullable,
                    metadata: li.metadata.clone(),
                },
                length: ll,
            })?;
            return Ok(Some(dt));
        }
    }
    Ok(None)
}

fn common_struct_fields_l2(
    graph: &mut PlanGraph,
    left_fields: &[Field],
    right_fields: &[Field],
    ansi_mode: bool,
) -> PlanResult<Option<DataTypeId>> {
    if left_fields.len() != right_fields.len() {
        return Ok(None);
    }
    let mut out = Vec::with_capacity(left_fields.len());
    let mut i = 0usize;
    let mut ok = true;
    while i < left_fields.len() && ok {
        let lf = &left_fields[i];
        let rf = &right_fields[i];
        match common_in_subquery_type_l2(graph, lf.data_type, rf.data_type, ansi_mode)? {
            Some(dt) => {
                out.push(Field {
                    name: lf.name,
                    data_type: dt,
                    nullable: lf.nullable || rf.nullable,
                    metadata: lf.metadata.clone(),
                });
            }
            None => {
                ok = false;
            }
        }
        i += 1;
    }
    if ok {
        let dt = graph.add_data_type(DataType::Struct { fields: out })?;
        Ok(Some(dt))
    } else {
        Ok(None)
    }
}

fn common_decimal_in_type(p1: u8, s1: i8, p2: u8, s2: i8) -> Option<DataType> {
    let int1 = (p1 as i32) - (s1 as i32);
    let int2 = (p2 as i32) - (s2 as i32);
    let max_int = if int1 > int2 { int1 } else { int2 };
    let max_scale = if s1 > s2 { s1 } else { s2 };
    let prec = max_int + (max_scale as i32);
    let clamped_prec = if prec > 38 {
        38u8
    } else if prec < 1 {
        1u8
    } else {
        prec as u8
    };
    let clamped_scale = if max_scale as i32 > clamped_prec as i32 {
        clamped_prec as i8
    } else {
        max_scale
    };
    Some(DataType::Decimal128 {
        precision: clamped_prec,
        scale: clamped_scale,
    })
}

fn int_decimal_precision(dt: &DataType) -> Option<u8> {
    match dt {
        DataType::Int8 => Some(3),
        DataType::Int16 => Some(5),
        DataType::Int32 => Some(10),
        DataType::Int64 => Some(20),
        _ => None,
    }
}

fn common_in_subquery_type_id(
    graph: &mut PlanGraph,
    left_id: DataTypeId,
    right_id: DataTypeId,
    ansi_mode: bool,
) -> PlanResult<Option<DataTypeId>> {
    if let Some(scalar) = common_in_subquery_scalar_type_id(graph, left_id, right_id, ansi_mode)? {
        return Ok(Some(scalar));
    }
    let Some(left) = graph.data_type(left_id).cloned() else {
        return Ok(None);
    };
    let Some(right) = graph.data_type(right_id).cloned() else {
        return Ok(None);
    };
    if let Some(lf) = left.as_struct_fields() {
        let Some(rf) = right.as_struct_fields() else {
            return Ok(None);
        };
        return common_struct_fields_l2(graph, lf, rf, ansi_mode);
    }
    if let Some(li) = left.as_list_item() {
        let Some(ri) = right.as_list_item() else {
            return Ok(None);
        };
        if let Some(elem_dt) =
            common_in_subquery_type_l2(graph, li.data_type, ri.data_type, ansi_mode)?
        {
            let dt = graph.add_data_type(DataType::List {
                item: Field {
                    name: li.name,
                    data_type: elem_dt,
                    nullable: li.nullable || ri.nullable,
                    metadata: li.metadata.clone(),
                },
            })?;
            return Ok(Some(dt));
        }
        return Ok(None);
    }
    if let Some(li) = left.as_large_list_item() {
        let Some(ri) = right.as_large_list_item() else {
            return Ok(None);
        };
        if let Some(elem_dt) =
            common_in_subquery_type_l2(graph, li.data_type, ri.data_type, ansi_mode)?
        {
            let dt = graph.add_data_type(DataType::LargeList {
                item: Field {
                    name: li.name,
                    data_type: elem_dt,
                    nullable: li.nullable || ri.nullable,
                    metadata: li.metadata.clone(),
                },
            })?;
            return Ok(Some(dt));
        }
        return Ok(None);
    }
    if let Some((li, ll)) = left.as_fixed_size_list() {
        let Some((ri, rl)) = right.as_fixed_size_list() else {
            return Ok(None);
        };
        if ll == rl
            && let Some(elem_dt) =
                common_in_subquery_type_l2(graph, li.data_type, ri.data_type, ansi_mode)?
        {
            let dt = graph.add_data_type(DataType::FixedSizeList {
                item: Field {
                    name: li.name,
                    data_type: elem_dt,
                    nullable: li.nullable || ri.nullable,
                    metadata: li.metadata.clone(),
                },
                length: ll,
            })?;
            return Ok(Some(dt));
        }
    }
    Ok(None)
}

#[derive(Clone, Copy)]
enum InScalarClass {
    Int(u8),
    Float32,
    Float64,
    Decimal128(u8, i8),
    Other,
}

fn classify_in_scalar(dt: &DataType) -> InScalarClass {
    match dt {
        DataType::Int8 => InScalarClass::Int(1),
        DataType::Int16 => InScalarClass::Int(2),
        DataType::Int32 => InScalarClass::Int(3),
        DataType::Int64 => InScalarClass::Int(4),
        DataType::Float32 => InScalarClass::Float32,
        DataType::Float64 => InScalarClass::Float64,
        DataType::Decimal128 { precision, scale } => InScalarClass::Decimal128(*precision, *scale),
        _ => InScalarClass::Other,
    }
}

fn signed_int_from_rank(rank: u8) -> Option<DataType> {
    match rank {
        2 => Some(DataType::Int16),
        3 => Some(DataType::Int32),
        4 => Some(DataType::Int64),
        _ => None,
    }
}

fn common_in_subquery_scalar_type(
    left: &DataType,
    right: &DataType,
    ansi_mode: bool,
) -> Option<DataType> {
    match (classify_in_scalar(left), classify_in_scalar(right)) {
        (InScalarClass::Int(a), InScalarClass::Int(b)) => {
            let max_rank = if a > b { a } else { b };
            if max_rank > 1 {
                signed_int_from_rank(max_rank)
            } else {
                common_in_subquery_string_temporal_type(left, right, ansi_mode)
            }
        }
        (InScalarClass::Int(_), InScalarClass::Float32)
        | (InScalarClass::Float32, InScalarClass::Int(_)) => {
            if ansi_mode {
                Some(DataType::Float64)
            } else {
                Some(DataType::Float32)
            }
        }
        (
            InScalarClass::Int(_)
            | InScalarClass::Float32
            | InScalarClass::Float64
            | InScalarClass::Decimal128(..),
            InScalarClass::Float64,
        )
        | (
            InScalarClass::Float64,
            InScalarClass::Int(_) | InScalarClass::Float32 | InScalarClass::Decimal128(..),
        ) => Some(DataType::Float64),
        (InScalarClass::Decimal128(..), InScalarClass::Float32)
        | (InScalarClass::Float32, InScalarClass::Decimal128(..)) => Some(DataType::Float64),
        (InScalarClass::Decimal128(p1, s1), InScalarClass::Decimal128(p2, s2)) => {
            common_decimal_in_type(p1, s1, p2, s2)
        }
        (InScalarClass::Decimal128(p1, s1), _) => {
            let p2 = int_decimal_precision(right)?;
            common_decimal_in_type(p1, s1, p2, 0)
        }
        (_, InScalarClass::Decimal128(p2, s2)) => {
            let p1 = int_decimal_precision(left)?;
            common_decimal_in_type(p1, 0, p2, s2)
        }
        _ => common_in_subquery_string_temporal_type(left, right, ansi_mode),
    }
}

fn is_in_string_type(dt: &DataType) -> bool {
    dt.is_string()
}

fn is_in_date_type(dt: &DataType) -> bool {
    dt.is_date()
}

fn common_in_subquery_string_temporal_type(
    left: &DataType,
    right: &DataType,
    ansi_mode: bool,
) -> Option<DataType> {
    if is_in_string_type(left) {
        if is_in_string_type(right) {
            return Some(DataType::Utf8);
        }
        return common_in_subquery_string_other_type(right, ansi_mode);
    }
    if is_in_string_type(right) {
        return common_in_subquery_string_other_type(left, ansi_mode);
    }
    if is_in_date_type(left) && is_in_date_type(right) {
        return Some(DataType::Date32);
    }
    if let Some((u1, z1)) = left.as_timestamp() {
        if let Some((u2, z2)) = right.as_timestamp() {
            let unit = max_in_time_unit(u1, u2);
            let zone = combine_in_timestamp_zones(z1, z2);
            return Some(DataType::Timestamp { unit, zone });
        }
        if is_in_date_type(right) {
            let zone = normalize_in_timestamp_zone(z1);
            return Some(DataType::Timestamp { unit: u1, zone });
        }
        return None;
    }
    if is_in_date_type(left)
        && let Some((u2, z2)) = right.as_timestamp()
    {
        let zone = normalize_in_timestamp_zone(z2);
        return Some(DataType::Timestamp { unit: u2, zone });
    }
    None
}

fn normalize_in_timestamp_zone(zone: TimestampZone) -> TimestampZone {
    if zone == TimestampZone::None {
        TimestampZone::None
    } else {
        TimestampZone::Local
    }
}

fn combine_in_timestamp_zones(z1: TimestampZone, z2: TimestampZone) -> TimestampZone {
    if z1 == TimestampZone::None && z2 == TimestampZone::None {
        TimestampZone::None
    } else if z1 == z2 {
        z1
    } else {
        TimestampZone::Local
    }
}

fn max_in_time_unit(a: TimeUnit, b: TimeUnit) -> TimeUnit {
    match (a, b) {
        (TimeUnit::Nanosecond, _) | (_, TimeUnit::Nanosecond) => TimeUnit::Nanosecond,
        (TimeUnit::Microsecond, _) | (_, TimeUnit::Microsecond) => TimeUnit::Microsecond,
        (TimeUnit::Millisecond, _) | (_, TimeUnit::Millisecond) => TimeUnit::Millisecond,
        (TimeUnit::Second, TimeUnit::Second) => TimeUnit::Second,
    }
}

fn common_in_subquery_string_other_type(other: &DataType, ansi_mode: bool) -> Option<DataType> {
    if !ansi_mode {
        return Some(DataType::Utf8);
    }
    match other {
        DataType::Int8
        | DataType::Int16
        | DataType::Int32
        | DataType::Int64
        | DataType::UInt8
        | DataType::UInt16
        | DataType::UInt32
        | DataType::UInt64 => Some(DataType::Int64),
        DataType::Float32
        | DataType::Float64
        | DataType::Decimal128 { .. }
        | DataType::Decimal256 { .. } => Some(DataType::Float64),
        DataType::Boolean => Some(DataType::Boolean),
        DataType::Date32 | DataType::Date64 => Some(DataType::Date32),
        DataType::Timestamp { zone, .. } => Some(DataType::Timestamp {
            unit: TimeUnit::Microsecond,
            zone: normalize_in_timestamp_zone(*zone),
        }),
        _ => Some(DataType::Utf8),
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

fn agg_grouping_contains_expr(
    graph: &PlanGraph,
    existing: &[(ExpressionId, bool)],
    target: ExpressionId,
) -> bool {
    if !sail_plan_core::graph::expr_is_safe_to_share(graph, target) {
        return false;
    }
    let mut i = 0usize;
    while i < existing.len() {
        if sail_plan_core::graph::expr_is_safe_to_share(graph, existing[i].0)
            && sail_plan_core::graph::exprs_equal_bound(graph, existing[i].0, target)
        {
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

struct CorrelatedSiteCounter {
    sites: usize,
}

impl sail_plan_core::rewrite::RelationVisitor for CorrelatedSiteCounter {
    fn visit(
        &mut self,
        graph: &PlanGraph,
        _id: RelationId,
        relation: &Relation,
    ) -> PlanResult<sail_plan_core::rewrite::WalkControl> {
        let mut exprs = Vec::new();
        relation.kind.push_root_expressions(&mut exprs);
        let mut i = 0usize;
        while i < exprs.len() {
            if expression_has_outer_ref(graph, exprs[i]) {
                self.sites += 1;
            }
            i += 1;
        }
        Ok(sail_plan_core::rewrite::WalkControl::Continue)
    }
}

fn count_correlated_sites(graph: &PlanGraph, root: RelationId) -> usize {
    let mut counter = CorrelatedSiteCounter { sites: 0 };
    let _ = sail_plan_core::rewrite::walk_relations_unique(graph, &[root], &mut counter);
    counter.sites
}

/// Strips all `OuterReference` predicates from a subquery relation across stacked filters,
/// joins with correlations on one or both sides, aggregates, windows, generators, and
/// projections, promoting correlated non-column inner equality keys (such as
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
    let mut remaining_sites = count_correlated_sites(graph, current);
    while remaining_sites > 0 {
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
                let next_sites = count_correlated_sites(graph, current);
                if next_sites >= remaining_sites {
                    break;
                }
                remaining_sites = next_sites;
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
    let mut remaining_sites = count_correlated_sites(graph, current);
    while remaining_sites > 0 {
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
                let next_sites = count_correlated_sites(graph, current);
                if next_sites >= remaining_sites {
                    break;
                }
                remaining_sites = next_sites;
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

fn normalize_float_to_string_cast_expr(
    graph: &mut PlanGraph,
    expr_id: ExpressionId,
    boolean_type: DataTypeId,
    origin: Origin,
) -> PlanResult<ExpressionId> {
    let Some(expr) = graph.expression(expr_id).cloned() else {
        return Ok(expr_id);
    };
    let ExpressionKind::Cast(cast) = expr.kind else {
        return Ok(expr_id);
    };
    let Some(target_dt) = graph.data_type(cast.target_type) else {
        return Ok(expr_id);
    };
    if !matches!(
        target_dt,
        DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View
    ) {
        return Ok(expr_id);
    }
    let Some(src_field) = graph.expression_field(cast.expression).cloned() else {
        return Ok(expr_id);
    };
    let Some(src_dt) = graph.data_type(src_field.data_type).cloned() else {
        return Ok(expr_id);
    };
    let zero_val = match src_dt {
        DataType::Float32 => Value::Float32Bits(0),
        DataType::Float64 => Value::Float64Bits(0),
        _ => return Ok(expr_id),
    };
    let zero_sym = graph.intern_symbol("__sail_zero")?;
    let zero_val_id = graph.add_value(zero_val)?;
    let zero_lit = graph.add_expression(Expression {
        kind: ExpressionKind::Literal(TypedValue {
            data_type: src_field.data_type,
            value: Some(zero_val_id),
        }),
        field: Deferred::Ready(Field::new(zero_sym, src_field.data_type, false)),
        properties: Deferred::Ready(ExpressionProperties::constant_total()),
        origin,
    })?;
    let is_zero = graph.add_expression(Expression {
        kind: ExpressionKind::Binary {
            operator: BinaryOperator::Equal,
            left: cast.expression,
            right: zero_lit,
        },
        field: Deferred::Ready(Field::new(zero_sym, boolean_type, src_field.nullable)),
        properties: Deferred::Ready(ExpressionProperties::pure_total()),
        origin,
    })?;
    let normalized = graph.add_expression(Expression {
        kind: ExpressionKind::Case(CaseExpression {
            operand: None,
            when_then: vec![(is_zero, zero_lit)],
            else_expr: Some(cast.expression),
        }),
        field: Deferred::Ready(src_field),
        properties: Deferred::Ready(ExpressionProperties::pure_total()),
        origin,
    })?;
    graph.add_expression(Expression {
        kind: ExpressionKind::Cast(CastExpression {
            expression: normalized,
            target_type: cast.target_type,
            naming: cast.naming,
            is_try: cast.is_try,
        }),
        field: expr.field,
        properties: expr.properties,
        origin: expr.origin,
    })
}

fn materialize_complex_corr_keys(
    graph: &mut PlanGraph,
    mut base_rel: RelationId,
    mut base_schema: RelationSchema,
    outer_conjuncts: &[ExpressionId],
    boolean_type: DataTypeId,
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
            let materialized_expr =
                normalize_float_to_string_cast_expr(graph, inner_expr, boolean_type, origin)?;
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
            extra_exprs.push((materialized_expr, key_attr));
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

fn can_defer_corr_materialization_across(wrapper: &OuterFilterWrapper) -> bool {
    match wrapper {
        OuterFilterWrapper::SubqueryAlias(_, _, _)
        | OuterFilterWrapper::NonCorrFilter(_, _, _)
        | OuterFilterWrapper::Project(_, _, _) => true,
        OuterFilterWrapper::JoinLeft(join, _, _) => matches!(
            join.kind,
            JoinKind::Inner | JoinKind::Cross | JoinKind::LeftSemi | JoinKind::LeftAnti
        ),
        OuterFilterWrapper::JoinRight(join, _, _) => {
            matches!(join.kind, JoinKind::Inner | JoinKind::Cross)
        }
        _ => false,
    }
}

fn split_wrappers_before_first_agg_or_window(
    wrappers: Vec<OuterFilterWrapper>,
) -> (Vec<OuterFilterWrapper>, Vec<OuterFilterWrapper>) {
    let mut cut = wrappers.len();
    while cut > 0 && can_defer_corr_materialization_across(&wrappers[cut - 1]) {
        cut -= 1;
    }
    let mut above = Vec::with_capacity(cut);
    let mut below = Vec::with_capacity(wrappers.len() - cut);
    for (idx, w) in wrappers.into_iter().enumerate() {
        if idx < cut {
            above.push(w);
        } else {
            below.push(w);
        }
    }
    (above, below)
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
    if !wrappers_have_agg_or_window(wrappers.as_slice()) {
        let inner_corr_attrs = collect_resolved_column_attrs(graph, outer);
        let converted_outer = convert_outer_refs_list(graph, outer)?;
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
        return Ok((rebuilt, outer_pred));
    }
    let (above_wrappers, below_wrappers) = split_wrappers_before_first_agg_or_window(wrappers);
    let (mid_rel, mid_schema) = if below_wrappers.is_empty() {
        (base_rel, base_schema)
    } else {
        let raw_attrs = collect_resolved_column_attrs(graph, outer);
        let mid_rel = rebuild_outer_filter_wrappers(
            graph,
            below_wrappers,
            base_rel,
            base_schema,
            raw_attrs.as_slice(),
        )?;
        let mid_schema = graph.require_relation_schema(mid_rel, origin)?.clone();
        (mid_rel, mid_schema)
    };
    let (mat_rel, mat_schema, effective_outer) =
        materialize_complex_corr_keys(graph, mid_rel, mid_schema, outer, boolean_type, origin)?;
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
        above_wrappers,
        mat_rel,
        mat_schema,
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
    let mut visited = vec![false; graph.relations().len()];
    let mut keep_going = true;
    while keep_going {
        let idx = cur.0 as usize;
        if idx >= visited.len() || visited[idx] {
            keep_going = false;
        } else {
            visited[idx] = true;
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
    }
    Ok((cur, offset, zero_limit))
}

fn is_guaranteed_single_row_aggregate(graph: &PlanGraph, rel_id: RelationId) -> bool {
    let mut cur = rel_id;
    let mut visited = vec![false; graph.relations().len()];
    let mut done = false;
    let mut result = false;
    while !done {
        let idx = cur.0 as usize;
        if idx >= visited.len() || visited[idx] {
            done = true;
        } else {
            visited[idx] = true;
            match graph.relation(cur) {
                Some(rel) => match &rel.kind {
                    RelationKind::Aggregate(agg) => {
                        result = agg.grouping.is_empty() && agg.having.is_none();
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
    }
    result
}

fn build_join_pair_predicate(
    graph: &mut PlanGraph,
    pair: JoinKeyPair,
    null_aware: bool,
    boolean_type: DataTypeId,
    origin: Origin,
) -> PlanResult<ExpressionId> {
    let eq_op = if pair.null_safe {
        BinaryOperator::IsNotDistinctFrom
    } else {
        BinaryOperator::Equal
    };
    let eq_name = graph.intern_symbol("eq")?;
    let eq_expr = graph.add_expression(Expression {
        kind: ExpressionKind::Binary {
            operator: eq_op,
            left: pair.left,
            right: pair.right,
        },
        field: Deferred::Ready(Field::new(eq_name, boolean_type, true)),
        properties: Deferred::Ready(ExpressionProperties::pure_total()),
        origin,
    })?;
    if !null_aware || pair.null_safe {
        return Ok(eq_expr);
    }
    let null_name = graph.intern_symbol("is_null")?;
    let l_null = graph.add_expression(Expression {
        kind: ExpressionKind::Unary {
            operator: UnaryOperator::IsNull,
            expression: pair.left,
        },
        field: Deferred::Ready(Field::new(null_name, boolean_type, false)),
        properties: Deferred::Ready(ExpressionProperties::pure_total()),
        origin,
    })?;
    let r_null = graph.add_expression(Expression {
        kind: ExpressionKind::Unary {
            operator: UnaryOperator::IsNull,
            expression: pair.right,
        },
        field: Deferred::Ready(Field::new(null_name, boolean_type, false)),
        properties: Deferred::Ready(ExpressionProperties::pure_total()),
        origin,
    })?;
    let or_name = graph.intern_symbol("or")?;
    let or_l = graph.add_expression(Expression {
        kind: ExpressionKind::Binary {
            operator: BinaryOperator::Or,
            left: eq_expr,
            right: l_null,
        },
        field: Deferred::Ready(Field::new(or_name, boolean_type, true)),
        properties: Deferred::Ready(ExpressionProperties::pure_total()),
        origin,
    })?;
    graph.add_expression(Expression {
        kind: ExpressionKind::Binary {
            operator: BinaryOperator::Or,
            left: or_l,
            right: r_null,
        },
        field: Deferred::Ready(Field::new(or_name, boolean_type, true)),
        properties: Deferred::Ready(ExpressionProperties::pure_total()),
        origin,
    })
}

fn conjoin_pair_exprs(
    graph: &mut PlanGraph,
    mut acc: Option<ExpressionId>,
    pairs: &[JoinKeyPair],
    null_aware: bool,
    boolean_type: DataTypeId,
    and_name: SymbolId,
    origin: Origin,
) -> PlanResult<Option<ExpressionId>> {
    let mut i = 0usize;
    while i < pairs.len() {
        let pred = build_join_pair_predicate(graph, pairs[i], null_aware, boolean_type, origin)?;
        acc = match acc {
            Some(prev) => Some(graph.add_expression(Expression {
                kind: ExpressionKind::Binary {
                    operator: BinaryOperator::And,
                    left: prev,
                    right: pred,
                },
                field: Deferred::Ready(Field::new(and_name, boolean_type, true)),
                properties: Deferred::Ready(ExpressionProperties::pure_total()),
                origin,
            })?),
            None => Some(pred),
        };
        i += 1;
    }
    Ok(acc)
}

#[expect(clippy::too_many_arguments)]
fn lower_value_exists_with_offset(
    graph: &mut PlanGraph,
    left: RelationId,
    left_schema: &RelationSchema,
    clean_sub: RelationId,
    sub_schema: &RelationSchema,
    equi_keys: Vec<JoinKeyPair>,
    residual_filter: Option<ExpressionId>,
    offset: u64,
    negated: bool,
    nullable: bool,
    boolean_type: DataTypeId,
    prepared: &PreparedSubqueryFunctions,
    origin: Origin,
) -> PlanResult<(RelationId, ExpressionId)> {
    let int64_type = graph.add_data_type(DataType::Int64)?;
    let rid_name = graph.intern_symbol("__sail_exists_rid")?;
    let rid_attr_id = graph.allocate_attribute_id()?;
    let rid_attr = Attribute {
        id: rid_attr_id,
        field: Field::new(rid_name, int64_type, false),
    };
    let mut left_with_rid_attrs = left_schema.attributes.clone();
    left_with_rid_attrs.push(rid_attr);
    let left_with_rid_schema = RelationSchema::new(left_with_rid_attrs);
    let left_with_rid = graph.add_relation_detached(Relation {
        kind: RelationKind::MonotonicId(MonotonicId {
            input: left,
            column_name: rid_name,
        }),
        schema: Deferred::Ready(left_with_rid_schema.clone()),
        origin,
    })?;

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

    let mut grouping = Vec::with_capacity(left_with_rid_schema.attributes.len());
    let mut agg_attrs = Vec::with_capacity(left_with_rid_schema.attributes.len() + 1);
    append_grouping_col_exprs(
        graph,
        left_with_rid_schema.attributes.as_slice(),
        origin,
        &mut grouping,
        &mut agg_attrs,
    )?;

    let hit_col = graph.add_expression(Expression {
        kind: ExpressionKind::Column(ColumnReference::Resolved(hit_attr.id)),
        field: Deferred::Ready(Field::new(hit_name, boolean_type, true)),
        properties: Deferred::Ready(ExpressionProperties::pure_total()),
        origin,
    })?;
    let cnt_name = graph.intern_symbol("__sail_exists_cnt")?;
    let (count_call, cnt_type, cnt_nullable) = add_prepared_system_call(
        graph,
        prepared,
        SubqueryPreparedCallKind::CountBoolean,
        vec![CallArgument {
            name: None,
            expression: hit_col,
        }],
        cnt_name,
        &DataType::Int64,
        false,
        origin,
    )?;
    let cnt_attr_id = graph.allocate_attribute_id()?;
    let cnt_attr = Attribute {
        id: cnt_attr_id,
        field: Field::new(cnt_name, cnt_type, cnt_nullable),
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
            slot_mapping: None,
        }),
        schema: Deferred::Ready(agg_schema),
        origin,
    })?;

    let cnt_col = graph.add_expression(Expression {
        kind: ExpressionKind::Column(ColumnReference::Resolved(cnt_attr.id)),
        field: Deferred::Ready(cnt_attr.field),
        properties: Deferred::Ready(ExpressionProperties::pure_total()),
        origin,
    })?;
    let offset_i64 = if offset > i64::MAX as u64 {
        i64::MAX
    } else {
        offset as i64
    };
    let off_val = graph.add_value(Value::Int64(offset_i64))?;
    let off_name = graph.intern_symbol("__sail_exists_offset")?;
    let off_lit = graph.add_expression(Expression {
        kind: ExpressionKind::Literal(TypedValue {
            data_type: int64_type,
            value: Some(off_val),
        }),
        field: Deferred::Ready(Field::new(off_name, int64_type, false)),
        properties: Deferred::Ready(ExpressionProperties::pure_total()),
        origin,
    })?;
    let cmp_op = if negated {
        BinaryOperator::LessThanOrEqual
    } else {
        BinaryOperator::GreaterThan
    };
    let flag_name = graph.intern_symbol("exists")?;
    let flag_expr = graph.add_expression(Expression {
        kind: ExpressionKind::Binary {
            operator: cmp_op,
            left: cnt_col,
            right: off_lit,
        },
        field: Deferred::Ready(Field::new(flag_name, boolean_type, nullable)),
        properties: Deferred::Ready(ExpressionProperties::pure_total()),
        origin,
    })?;
    Ok((agg_rel, flag_expr))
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
    prepared: &PreparedSubqueryFunctions,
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

    let hit_col = graph.add_expression(Expression {
        kind: ExpressionKind::Column(ColumnReference::Resolved(hit_attr.id)),
        field: Deferred::Ready(Field::new(hit_name, boolean_type, true)),
        properties: Deferred::Ready(ExpressionProperties::pure_total()),
        origin,
    })?;
    let cnt_name = graph.intern_symbol("__sail_exists_cnt")?;
    let (count_call, cnt_type, cnt_nullable) = add_prepared_system_call(
        graph,
        prepared,
        SubqueryPreparedCallKind::CountBoolean,
        vec![CallArgument {
            name: None,
            expression: hit_col,
        }],
        cnt_name,
        &DataType::Int64,
        false,
        origin,
    )?;
    let cnt_attr_id = graph.allocate_attribute_id()?;
    let cnt_attr = Attribute {
        id: cnt_attr_id,
        field: Field::new(cnt_name, cnt_type, cnt_nullable),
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
            slot_mapping: None,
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
    let mut visited = vec![false; graph.expressions().len()];
    let mut keep_going = true;
    while keep_going {
        let idx = current.0 as usize;
        if idx >= visited.len() || visited[idx] {
            keep_going = false;
        } else {
            visited[idx] = true;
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
    }
    found
}

fn is_struct_function_call(graph: &PlanGraph, expr_id: ExpressionId) -> bool {
    let Some(expr) = graph.expression(expr_id) else {
        return false;
    };
    let ExpressionKind::FunctionCall(call) = &expr.kind else {
        return false;
    };
    let Deferred::Ready(fn_id) = call.function else {
        return false;
    };
    let Some(def) = graph.resources().function(fn_id) else {
        return false;
    };
    match graph.symbols().get(def.key.name) {
        Some(name) => name.eq_ignore_ascii_case("struct"),
        None => false,
    }
}

fn extract_struct_fields_as_exprs(
    graph: &mut PlanGraph,
    lhs_expr: ExpressionId,
    lhs_nullable: bool,
    fields: &[Field],
    utf8_type: DataTypeId,
    origin: Origin,
) -> PlanResult<Vec<ExpressionId>> {
    let mut out = Vec::with_capacity(fields.len());
    let mut i = 0usize;
    while i < fields.len() {
        let field = &fields[i];
        let name_val = graph.add_value(Value::Utf8(field.name))?;
        let key_expr = graph.add_expression(Expression {
            kind: ExpressionKind::Literal(TypedValue {
                data_type: utf8_type,
                value: Some(name_val),
            }),
            field: Deferred::Ready(Field::new(field.name, utf8_type, false)),
            properties: Deferred::Ready(ExpressionProperties::constant_total()),
            origin,
        })?;
        let extracted = graph.add_expression(Expression {
            kind: ExpressionKind::ExtractValue {
                child: lhs_expr,
                extraction: key_expr,
            },
            field: Deferred::Ready(Field {
                name: field.name,
                data_type: field.data_type,
                nullable: lhs_nullable || field.nullable,
                metadata: field.metadata.clone(),
            }),
            properties: Deferred::Ready(ExpressionProperties::pure_total()),
            origin,
        })?;
        out.push(extracted);
        i += 1;
    }
    Ok(out)
}

fn struct_call_arg_exprs(graph: &PlanGraph, lhs_expr: ExpressionId) -> Option<Vec<ExpressionId>> {
    if !is_struct_function_call(graph, lhs_expr) {
        return None;
    }
    let expr = graph.expression(lhs_expr)?;
    let ExpressionKind::FunctionCall(call) = &expr.kind else {
        return None;
    };
    let mut out = Vec::with_capacity(call.arguments.len());
    let mut i = 0usize;
    while i < call.arguments.len() {
        out.push(call.arguments[i].expression);
        i += 1;
    }
    Some(out)
}

fn extract_in_lhs_tuple_exprs(
    graph: &mut PlanGraph,
    lhs_expr: ExpressionId,
    expected_len: usize,
    origin: Origin,
) -> PlanResult<Vec<ExpressionId>> {
    if expected_len == 1 {
        return Ok(vec![lhs_expr]);
    }
    if let Some(arg_exprs) = struct_call_arg_exprs(graph, lhs_expr)
        && arg_exprs.len() == expected_len
    {
        return Ok(arg_exprs);
    }
    let Some(lhs_field) = graph.expression_field(lhs_expr).cloned() else {
        return Err(PlanError::InvalidProjection { origin });
    };
    let Some(DataType::Struct { fields }) = graph.data_type(lhs_field.data_type).cloned() else {
        return Err(PlanError::InvalidProjection { origin });
    };
    if fields.len() != expected_len {
        return Err(PlanError::InvalidProjection { origin });
    }
    let utf8_type = graph.add_data_type(DataType::Utf8)?;
    extract_struct_fields_as_exprs(
        graph,
        lhs_expr,
        lhs_field.nullable,
        fields.as_slice(),
        utf8_type,
        origin,
    )
}

fn build_in_subquery_key_pairs_loop(
    graph: &mut PlanGraph,
    lhs_parts: &[ExpressionId],
    sub_attrs: &[Attribute],
    origin: Origin,
) -> PlanResult<Vec<JoinKeyPair>> {
    let n = sub_attrs.len();
    let mut pairs = Vec::with_capacity(n);
    let mut i = 0usize;
    while i < n {
        let attr = sub_attrs[i].clone();
        let rhs_col = graph.add_expression(Expression {
            kind: ExpressionKind::Column(ColumnReference::Resolved(attr.id)),
            field: Deferred::Ready(attr.field),
            properties: Deferred::Ready(ExpressionProperties::pure_total()),
            origin,
        })?;
        let (coerced_lhs, coerced_rhs) =
            coerce_in_subquery_key_pair(graph, lhs_parts[i], rhs_col, origin)?;
        pairs.push(JoinKeyPair {
            left: coerced_lhs,
            right: coerced_rhs,
            null_safe: false,
        });
        i += 1;
    }
    Ok(pairs)
}

fn build_in_subquery_key_pairs(
    graph: &mut PlanGraph,
    lhs_expr: ExpressionId,
    sub_schema: &RelationSchema,
    origin: Origin,
) -> PlanResult<Vec<JoinKeyPair>> {
    let n = sub_schema.attributes.len();
    if n == 0 {
        return Err(PlanError::InvalidProjection { origin });
    }
    let lhs_parts = extract_in_lhs_tuple_exprs(graph, lhs_expr, n, origin)?;
    build_in_subquery_key_pairs_loop(
        graph,
        lhs_parts.as_slice(),
        sub_schema.attributes.as_slice(),
        origin,
    )
}

struct ScopedOuterRefToColumnRewriter<'a> {
    left_schema: &'a RelationSchema,
}

impl ExpressionRewriter for ScopedOuterRefToColumnRewriter<'_> {
    fn rewrite(
        &mut self,
        graph: &mut PlanGraph,
        _id: ExpressionId,
        expression: Expression,
        mapped: &[Option<ExpressionId>],
    ) -> PlanResult<ExpressionId> {
        let origin = expression.origin;
        match expression.kind {
            ExpressionKind::OuterReference { attribute }
                if self.left_schema.find_attribute(attribute).is_some() =>
            {
                graph.add_expression(Expression {
                    kind: ExpressionKind::Column(ColumnReference::Resolved(attribute)),
                    field: expression.field,
                    properties: expression.properties,
                    origin,
                })
            }
            _ => rebuild_analyzed_expression(graph, expression, mapped),
        }
    }
}

fn convert_outer_refs_in_schema(
    graph: &mut PlanGraph,
    root: ExpressionId,
    left_schema: &RelationSchema,
) -> PlanResult<ExpressionId> {
    if !expression_has_outer_ref(graph, root) {
        return Ok(root);
    }
    let mut rewriter = ScopedOuterRefToColumnRewriter { left_schema };
    rewrite_expression(graph, root, false, &mut rewriter)
}

type OneRowProjectInfo = (Vec<SelectItem>, RelationSchema, Option<ExpressionId>);

fn unwrap_one_row_project_relation(
    graph: &PlanGraph,
    rel_id: RelationId,
    origin: Origin,
) -> PlanResult<Option<OneRowProjectInfo>> {
    let mut cur = rel_id;
    let mut filter_pred: Option<ExpressionId> = None;
    let mut proj_items: Option<Vec<SelectItem>> = None;
    let mut proj_schema: Option<RelationSchema> = None;
    let mut visited = vec![false; graph.relations().len()];
    let mut is_one_row = false;
    let mut done = false;
    while !done {
        let idx = cur.0 as usize;
        if idx >= visited.len() || visited[idx] {
            done = true;
            continue;
        }
        visited[idx] = true;
        let rel = graph.require_relation(cur, origin)?.clone();
        match rel.kind {
            RelationKind::SubqueryAlias(alias) => {
                cur = alias.input;
            }
            RelationKind::Filter(filter) => {
                if filter_pred.is_some() {
                    done = true;
                } else {
                    filter_pred = Some(filter.predicate);
                    cur = filter.input;
                }
            }
            RelationKind::Project(proj) => {
                if proj_items.is_some() || filter_pred.is_some() {
                    done = true;
                } else if let Deferred::Ready(schema) = rel.schema {
                    proj_items = Some(proj.items);
                    proj_schema = Some(schema);
                    cur = proj.input;
                } else {
                    done = true;
                }
            }
            RelationKind::Empty(empty) => {
                if empty.produce_one_row {
                    is_one_row = true;
                }
                done = true;
            }
            _ => {
                done = true;
            }
        }
    }
    if !is_one_row {
        return Ok(None);
    }
    match (proj_items, proj_schema) {
        (Some(items), Some(schema)) => Ok(Some((items, schema, filter_pred))),
        _ => Ok(None),
    }
}

fn convert_one_row_select_items(
    graph: &mut PlanGraph,
    items: &[SelectItem],
    left_schema: &RelationSchema,
    nullable_wrap_pred: Option<ExpressionId>,
    origin: Origin,
) -> PlanResult<Vec<SelectItem>> {
    let mut out = Vec::with_capacity(items.len());
    let mut i = 0usize;
    while i < items.len() {
        let converted = convert_single_one_row_select_item(
            graph,
            &items[i],
            left_schema,
            nullable_wrap_pred,
            origin,
        )?;
        out.push(converted);
        i += 1;
    }
    Ok(out)
}

fn convert_single_one_row_select_item(
    graph: &mut PlanGraph,
    item: &SelectItem,
    left_schema: &RelationSchema,
    nullable_wrap_pred: Option<ExpressionId>,
    origin: Origin,
) -> PlanResult<SelectItem> {
    match item {
        SelectItem::Expression {
            expression,
            alias,
            metadata,
        } => {
            let mut expr = convert_outer_refs_in_schema(graph, *expression, left_schema)?;
            if let Some(pred) = nullable_wrap_pred
                && let Some(field) = graph.expression_field(expr).cloned()
            {
                let mut nullable_field = field.clone();
                nullable_field.nullable = true;
                let null_lit = graph.add_expression(Expression {
                    kind: ExpressionKind::Literal(TypedValue {
                        data_type: field.data_type,
                        value: None,
                    }),
                    field: Deferred::Ready(nullable_field.clone()),
                    properties: Deferred::Ready(ExpressionProperties::constant_total()),
                    origin,
                })?;
                expr = graph.add_expression(Expression {
                    kind: ExpressionKind::Case(CaseExpression {
                        operand: None,
                        when_then: vec![(pred, expr)],
                        else_expr: Some(null_lit),
                    }),
                    field: Deferred::Ready(nullable_field),
                    properties: Deferred::Ready(ExpressionProperties::pure_total()),
                    origin,
                })?;
            }
            Ok(SelectItem::Expression {
                expression: expr,
                alias: *alias,
                metadata: metadata.clone(),
            })
        }
        other => Ok(other.clone()),
    }
}

#[expect(clippy::too_many_arguments)]
fn try_lower_one_row_lateral_join(
    graph: &mut PlanGraph,
    left: RelationId,
    left_schema: &RelationSchema,
    right: RelationId,
    kind: JoinKind,
    condition: Option<ExpressionId>,
    boolean_type: DataTypeId,
    and_name: SymbolId,
    origin: Origin,
) -> PlanResult<Option<RelationId>> {
    if !matches!(
        kind,
        JoinKind::Inner | JoinKind::Cross | JoinKind::LeftOuter
    ) {
        return Ok(None);
    }
    let Some((raw_items, right_schema, right_filter)) =
        unwrap_one_row_project_relation(graph, right, origin)?
    else {
        return Ok(None);
    };
    let converted_right_filter = match right_filter {
        Some(f) => Some(convert_outer_refs_in_schema(graph, f, left_schema)?),
        None => None,
    };
    let converted_cond = match condition {
        Some(c) => Some(convert_outer_refs_in_schema(graph, c, left_schema)?),
        None => None,
    };
    let combined_pred = combine_optional_filters(
        graph,
        converted_right_filter,
        converted_cond,
        boolean_type,
        and_name,
        origin,
    )?;
    if matches!(kind, JoinKind::LeftOuter) {
        return lower_one_row_lateral_left_outer(
            graph,
            left,
            left_schema,
            raw_items.as_slice(),
            &right_schema,
            combined_pred,
            origin,
        );
    }
    lower_one_row_lateral_inner(
        graph,
        left,
        left_schema,
        raw_items.as_slice(),
        &right_schema,
        combined_pred,
        origin,
    )
}

fn lower_one_row_lateral_left_outer(
    graph: &mut PlanGraph,
    left: RelationId,
    left_schema: &RelationSchema,
    raw_items: &[SelectItem],
    right_schema: &RelationSchema,
    combined_pred: Option<ExpressionId>,
    origin: Origin,
) -> PlanResult<Option<RelationId>> {
    let mut proj_items = Vec::with_capacity(left_schema.attributes.len() + raw_items.len());
    let mut out_attrs = Vec::with_capacity(left_schema.attributes.len() + raw_items.len());
    append_passthrough_select_items(
        graph,
        left_schema.attributes.as_slice(),
        origin,
        &mut proj_items,
        &mut out_attrs,
    )?;
    let right_items =
        convert_one_row_select_items(graph, raw_items, left_schema, combined_pred, origin)?;
    for item in right_items {
        proj_items.push(item);
    }
    let mut i = 0usize;
    while i < right_schema.attributes.len() {
        let mut attr = right_schema.attributes[i].clone();
        attr.field.nullable = true;
        out_attrs.push(attr);
        i += 1;
    }
    let rel = graph.add_relation_detached(Relation {
        kind: RelationKind::Project(Project {
            input: left,
            items: proj_items,
        }),
        schema: Deferred::Ready(RelationSchema::new(out_attrs)),
        origin,
    })?;
    Ok(Some(rel))
}

fn lower_one_row_lateral_inner(
    graph: &mut PlanGraph,
    left: RelationId,
    left_schema: &RelationSchema,
    raw_items: &[SelectItem],
    right_schema: &RelationSchema,
    combined_pred: Option<ExpressionId>,
    origin: Origin,
) -> PlanResult<Option<RelationId>> {
    let mut proj_items = Vec::with_capacity(left_schema.attributes.len() + raw_items.len());
    let mut out_attrs = Vec::with_capacity(left_schema.attributes.len() + raw_items.len());
    append_passthrough_select_items(
        graph,
        left_schema.attributes.as_slice(),
        origin,
        &mut proj_items,
        &mut out_attrs,
    )?;
    let right_items = convert_one_row_select_items(graph, raw_items, left_schema, None, origin)?;
    for item in right_items {
        proj_items.push(item);
    }
    append_attrs_to_vec(&mut out_attrs, right_schema.attributes.as_slice());
    let out_schema = RelationSchema::new(out_attrs);
    let proj = graph.add_relation_detached(Relation {
        kind: RelationKind::Project(Project {
            input: left,
            items: proj_items,
        }),
        schema: Deferred::Ready(out_schema.clone()),
        origin,
    })?;
    let final_rel = match combined_pred {
        Some(pred) => graph.add_relation_detached(Relation {
            kind: RelationKind::Filter(Filter {
                input: proj,
                predicate: pred,
            }),
            schema: Deferred::Ready(out_schema),
            origin,
        })?,
        None => proj,
    };
    Ok(Some(final_rel))
}

fn try_lower_one_row_scalar_subquery(
    graph: &mut PlanGraph,
    left_schema: &RelationSchema,
    subquery: RelationId,
    orig_nullable: bool,
    origin: Origin,
) -> PlanResult<Option<ExpressionId>> {
    let Some((items, _schema, filter_pred)) =
        unwrap_one_row_project_relation(graph, subquery, origin)?
    else {
        return Ok(None);
    };
    let Some(SelectItem::Expression { expression, .. }) = items.first() else {
        return Ok(None);
    };
    if !expression_has_outer_ref(graph, *expression)
        && !filter_pred.is_some_and(|p| expression_has_outer_ref(graph, p))
    {
        return Ok(None);
    }
    let converted_expr = convert_outer_refs_in_schema(graph, *expression, left_schema)?;
    if expression_has_outer_ref(graph, converted_expr) {
        return Ok(None);
    }
    let converted_filter = match filter_pred {
        Some(p) => {
            let cf = convert_outer_refs_in_schema(graph, p, left_schema)?;
            if expression_has_outer_ref(graph, cf) {
                return Ok(None);
            }
            Some(cf)
        }
        None => None,
    };
    if let Some(pred) = converted_filter
        && let Some(field) = graph.expression_field(converted_expr).cloned()
    {
        let mut nullable_field = field.clone();
        nullable_field.nullable = true;
        let null_lit = graph.add_expression(Expression {
            kind: ExpressionKind::Literal(TypedValue {
                data_type: field.data_type,
                value: None,
            }),
            field: Deferred::Ready(nullable_field.clone()),
            properties: Deferred::Ready(ExpressionProperties::constant_total()),
            origin,
        })?;
        let case_expr = graph.add_expression(Expression {
            kind: ExpressionKind::Case(CaseExpression {
                operand: None,
                when_then: vec![(pred, converted_expr)],
                else_expr: Some(null_lit),
            }),
            field: Deferred::Ready(nullable_field),
            properties: Deferred::Ready(ExpressionProperties::pure_total()),
            origin,
        })?;
        return Ok(Some(case_expr));
    }
    if orig_nullable
        && let Some(field) = graph.expression_field(converted_expr).cloned()
        && !field.nullable
    {
        let mut nullable_field = field.clone();
        nullable_field.nullable = true;
        let cast_expr = graph.add_expression(Expression {
            kind: ExpressionKind::Cast(CastExpression {
                expression: converted_expr,
                target_type: field.data_type,
                naming: CastNaming::Cast,
                is_try: false,
            }),
            field: Deferred::Ready(nullable_field),
            properties: Deferred::Ready(ExpressionProperties::pure_total()),
            origin,
        })?;
        return Ok(Some(cast_expr));
    }
    Ok(Some(converted_expr))
}

struct ContainsInSubqueryVisitor {
    found: bool,
}

impl sail_plan_core::rewrite::ExpressionVisitor for ContainsInSubqueryVisitor {
    fn visit(
        &mut self,
        _graph: &PlanGraph,
        _id: ExpressionId,
        expr: &Expression,
    ) -> PlanResult<sail_plan_core::rewrite::WalkControl> {
        if matches!(expr.kind, ExpressionKind::InSubquery { .. }) {
            self.found = true;
            return Ok(sail_plan_core::rewrite::WalkControl::Stop);
        }
        Ok(sail_plan_core::rewrite::WalkControl::Continue)
    }
}

fn expressions_contain_in_subquery(graph: &PlanGraph, roots: &[ExpressionId]) -> bool {
    let mut visitor = ContainsInSubqueryVisitor { found: false };
    let _ = sail_plan_core::rewrite::walk_expressions_unique(graph, roots, &mut visitor);
    visitor.found
}

fn is_expr_boolean(graph: &PlanGraph, expr_id: ExpressionId) -> bool {
    let Some(field) = graph.expression_field(expr_id) else {
        return false;
    };
    is_boolean_data_type(graph, field.data_type)
}

enum FoldedConst {
    Bool(bool),
    Null,
    Unknown,
}

fn extract_i64_literal(graph: &PlanGraph, expr_id: ExpressionId) -> Option<i64> {
    let expr = graph.expression(expr_id)?;
    let ExpressionKind::Literal(tv) = &expr.kind else {
        return None;
    };
    let val_id = tv.value?;
    match graph.value(val_id)? {
        Value::Int8(v) => Some(*v as i64),
        Value::Int16(v) => Some(*v as i64),
        Value::Int32(v) => Some(*v as i64),
        Value::Int64(v) => Some(*v),
        _ => None,
    }
}

enum FoldOp {
    Cast { is_boolean_target: bool },
    Not,
    IsNull,
    IsNotNull,
}

fn apply_fold_op(op: FoldOp, value: FoldedConst) -> FoldedConst {
    match op {
        FoldOp::Cast { is_boolean_target } => match value {
            FoldedConst::Null => FoldedConst::Null,
            FoldedConst::Bool(b) if is_boolean_target => FoldedConst::Bool(b),
            _ => FoldedConst::Unknown,
        },
        FoldOp::Not => match value {
            FoldedConst::Bool(b) => FoldedConst::Bool(!b),
            FoldedConst::Null => FoldedConst::Null,
            FoldedConst::Unknown => FoldedConst::Unknown,
        },
        FoldOp::IsNull => match value {
            FoldedConst::Null => FoldedConst::Bool(true),
            FoldedConst::Bool(_) => FoldedConst::Bool(false),
            FoldedConst::Unknown => FoldedConst::Unknown,
        },
        FoldOp::IsNotNull => match value {
            FoldedConst::Null => FoldedConst::Bool(false),
            FoldedConst::Bool(_) => FoldedConst::Bool(true),
            FoldedConst::Unknown => FoldedConst::Unknown,
        },
    }
}

fn fold_simple_const(graph: &PlanGraph, expr_id: ExpressionId) -> FoldedConst {
    let mut cur = expr_id;
    let mut visited = vec![false; graph.expressions().len()];
    let mut ops: Vec<FoldOp> = Vec::new();
    let mut result = FoldedConst::Unknown;
    let mut done = false;
    while !done {
        let idx = cur.0 as usize;
        if idx >= visited.len() || visited[idx] {
            done = true;
            continue;
        }
        visited[idx] = true;
        let Some(expr) = graph.expression(cur) else {
            done = true;
            continue;
        };
        match &expr.kind {
            ExpressionKind::Literal(tv) => {
                result = match tv.value {
                    None => FoldedConst::Null,
                    Some(val_id) => match graph.value(val_id) {
                        Some(Value::Boolean(b)) => FoldedConst::Bool(*b),
                        _ => FoldedConst::Unknown,
                    },
                };
                done = true;
            }
            ExpressionKind::Alias(a) => {
                cur = a.expression;
            }
            ExpressionKind::Cast(c) => {
                ops.push(FoldOp::Cast {
                    is_boolean_target: is_boolean_data_type(graph, c.target_type),
                });
                cur = c.expression;
            }
            ExpressionKind::Unary {
                operator,
                expression: child,
            } => match operator {
                UnaryOperator::Not => {
                    ops.push(FoldOp::Not);
                    cur = *child;
                }
                UnaryOperator::IsNull => {
                    if let Some(f) = graph.expression_field(*child)
                        && !f.nullable
                    {
                        result = FoldedConst::Bool(false);
                        done = true;
                    } else {
                        ops.push(FoldOp::IsNull);
                        cur = *child;
                    }
                }
                UnaryOperator::IsNotNull => {
                    if let Some(f) = graph.expression_field(*child)
                        && !f.nullable
                    {
                        result = FoldedConst::Bool(true);
                        done = true;
                    } else {
                        ops.push(FoldOp::IsNotNull);
                        cur = *child;
                    }
                }
                _ => {
                    done = true;
                }
            },
            ExpressionKind::Binary {
                operator,
                left,
                right,
            } => {
                if let (Some(l), Some(r)) = (
                    extract_i64_literal(graph, *left),
                    extract_i64_literal(graph, *right),
                ) {
                    result = match operator {
                        BinaryOperator::Equal | BinaryOperator::IsNotDistinctFrom => {
                            FoldedConst::Bool(l == r)
                        }
                        BinaryOperator::NotEqual => FoldedConst::Bool(l != r),
                        BinaryOperator::LessThan => FoldedConst::Bool(l < r),
                        BinaryOperator::LessThanOrEqual => FoldedConst::Bool(l <= r),
                        BinaryOperator::GreaterThan => FoldedConst::Bool(l > r),
                        BinaryOperator::GreaterThanOrEqual => FoldedConst::Bool(l >= r),
                        _ => FoldedConst::Unknown,
                    };
                }
                done = true;
            }
            _ => {
                done = true;
            }
        }
    }
    while let Some(op) = ops.pop() {
        result = apply_fold_op(op, result);
    }
    result
}

fn is_coalesce_function_call(
    graph: &PlanGraph,
    fn_ref: &Deferred<sail_plan_core::graph::FunctionId, sail_plan_core::graph::FunctionSyntax>,
) -> bool {
    let Deferred::Ready(fn_id) = fn_ref else {
        return false;
    };
    let Some(def) = graph.resources().function(*fn_id) else {
        return false;
    };
    match graph.symbols().get(def.key.name) {
        Some(name) => name.eq_ignore_ascii_case("coalesce"),
        None => false,
    }
}

fn is_if_function_call(
    graph: &PlanGraph,
    fn_ref: &Deferred<sail_plan_core::graph::FunctionId, sail_plan_core::graph::FunctionSyntax>,
) -> bool {
    let Deferred::Ready(fn_id) = fn_ref else {
        return false;
    };
    let Some(def) = graph.resources().function(*fn_id) else {
        return false;
    };
    match graph.symbols().get(def.key.name) {
        Some(name) => name.eq_ignore_ascii_case("if"),
        None => false,
    }
}

struct ContainsInnerColVisitor {
    found: bool,
}

impl sail_plan_core::rewrite::ExpressionVisitor for ContainsInnerColVisitor {
    fn visit(
        &mut self,
        _graph: &PlanGraph,
        _id: ExpressionId,
        expr: &Expression,
    ) -> PlanResult<sail_plan_core::rewrite::WalkControl> {
        if matches!(expr.kind, ExpressionKind::Column(_)) {
            self.found = true;
            return Ok(sail_plan_core::rewrite::WalkControl::Stop);
        }
        Ok(sail_plan_core::rewrite::WalkControl::Continue)
    }
}

fn expr_contains_inner_col(graph: &PlanGraph, root: ExpressionId) -> bool {
    let mut visitor = ContainsInnerColVisitor { found: false };
    let _ = sail_plan_core::rewrite::walk_expression_unique(graph, root, &mut visitor);
    visitor.found
}

fn filter_pred_has_only_outer_only_corr(graph: &PlanGraph, pred: ExpressionId) -> bool {
    let Ok(conjuncts) = split_conjuncts(graph, pred) else {
        return false;
    };
    let mut ok = true;
    let mut i = 0usize;
    while i < conjuncts.len() && ok {
        let c = conjuncts[i];
        if expression_has_outer_ref(graph, c) && expr_contains_inner_col(graph, c) {
            ok = false;
        }
        i += 1;
    }
    ok
}

fn relation_has_only_outer_only_corr(graph: &PlanGraph, rel: &Relation) -> bool {
    match &rel.kind {
        RelationKind::Filter(filter) => {
            if expression_has_outer_ref(graph, filter.predicate) {
                filter_pred_has_only_outer_only_corr(graph, filter.predicate)
            } else {
                true
            }
        }
        RelationKind::Join(join) => match &join.condition {
            Deferred::Ready(cond) => match cond.filter {
                Some(f) => !expression_has_outer_ref(graph, f),
                None => true,
            },
            Deferred::Pending(_) => true,
        },
        _ => true,
    }
}

struct OnlyOuterOnlyCorrVisitor {
    all_outer_only: bool,
}

impl sail_plan_core::rewrite::RelationVisitor for OnlyOuterOnlyCorrVisitor {
    fn visit(
        &mut self,
        graph: &PlanGraph,
        _id: RelationId,
        rel: &Relation,
    ) -> PlanResult<sail_plan_core::rewrite::WalkControl> {
        if !relation_has_only_outer_only_corr(graph, rel) {
            self.all_outer_only = false;
            return Ok(sail_plan_core::rewrite::WalkControl::Stop);
        }
        Ok(sail_plan_core::rewrite::WalkControl::Continue)
    }
}

fn subquery_has_only_outer_only_corr_filters(graph: &PlanGraph, root: RelationId) -> bool {
    let mut visitor = OnlyOuterOnlyCorrVisitor {
        all_outer_only: true,
    };
    let _ = sail_plan_core::rewrite::walk_relations_unique(graph, &[root], &mut visitor);
    visitor.all_outer_only
}

fn strip_alias_expr(graph: &PlanGraph, mut expr_id: ExpressionId) -> ExpressionId {
    let mut visited = vec![false; graph.expressions().len()];
    let mut keep_going = true;
    while keep_going {
        let idx = expr_id.0 as usize;
        if idx >= visited.len() || visited[idx] {
            keep_going = false;
        } else {
            visited[idx] = true;
            match graph.expression(expr_id) {
                Some(expr) => match &expr.kind {
                    ExpressionKind::Alias(a) => {
                        expr_id = a.expression;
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
    }
    expr_id
}

fn expr_is_non_volatile(graph: &PlanGraph, expr_id: ExpressionId) -> bool {
    match graph.expression(expr_id) {
        Some(expr) => match &expr.properties {
            Deferred::Ready(p) => !p.volatile,
            Deferred::Pending(_) => true,
        },
        None => false,
    }
}

enum EquivTask {
    Expr(ExpressionId, ExpressionId, bool),
    ExitExpr(ExpressionId),
    Rel(RelationId, RelationId),
    ExitRel(RelationId),
}

fn push_expr_slice_pairs(
    a: &[ExpressionId],
    b: &[ExpressionId],
    inside_subquery: bool,
    stack: &mut Vec<EquivTask>,
) -> bool {
    if a.len() != b.len() {
        return false;
    }
    let mut i = 0usize;
    while i < a.len() {
        stack.push(EquivTask::Expr(a[i], b[i], inside_subquery));
        i += 1;
    }
    true
}

fn push_values_row_pairs(
    a: &[Vec<ExpressionId>],
    b: &[Vec<ExpressionId>],
    stack: &mut Vec<EquivTask>,
) -> bool {
    if a.len() != b.len() {
        return false;
    }
    let mut ok = true;
    let mut i = 0usize;
    while i < a.len() && ok {
        if !push_expr_slice_pairs(a[i].as_slice(), b[i].as_slice(), true, stack) {
            ok = false;
        }
        i += 1;
    }
    ok
}

fn push_select_item_pair(a: &SelectItem, b: &SelectItem, stack: &mut Vec<EquivTask>) -> bool {
    match (a, b) {
        (
            SelectItem::Expression { expression: ea, .. },
            SelectItem::Expression { expression: eb, .. },
        ) => {
            stack.push(EquivTask::Expr(*ea, *eb, true));
            true
        }
        _ => false,
    }
}

fn push_select_item_pairs(a: &[SelectItem], b: &[SelectItem], stack: &mut Vec<EquivTask>) -> bool {
    if a.len() != b.len() {
        return false;
    }
    let mut ok = true;
    let mut i = 0usize;
    while i < a.len() && ok {
        if !push_select_item_pair(&a[i], &b[i], stack) {
            ok = false;
        }
        i += 1;
    }
    ok
}

fn push_join_cond_pairs(
    a: &Deferred<JoinCondition, sail_plan_core::graph::JoinCriteriaSyntax>,
    b: &Deferred<JoinCondition, sail_plan_core::graph::JoinCriteriaSyntax>,
    stack: &mut Vec<EquivTask>,
) -> bool {
    match (a, b) {
        (Deferred::Ready(ca), Deferred::Ready(cb)) => {
            if ca.null_aware != cb.null_aware || ca.equi_keys.len() != cb.equi_keys.len() {
                return false;
            }
            let mut ok = true;
            let mut i = 0usize;
            while i < ca.equi_keys.len() && ok {
                let ka = &ca.equi_keys[i];
                let kb = &cb.equi_keys[i];
                if ka.null_safe != kb.null_safe {
                    ok = false;
                } else {
                    stack.push(EquivTask::Expr(ka.left, kb.left, true));
                    stack.push(EquivTask::Expr(ka.right, kb.right, true));
                }
                i += 1;
            }
            if !ok {
                return false;
            }
            match (ca.filter, cb.filter) {
                (None, None) => true,
                (Some(fa), Some(fb)) => {
                    stack.push(EquivTask::Expr(fa, fb, true));
                    true
                }
                _ => false,
            }
        }
        _ => false,
    }
}

fn step_rel_equiv(
    graph: &PlanGraph,
    a: RelationId,
    b: RelationId,
    stack: &mut Vec<EquivTask>,
) -> bool {
    if a.0 == b.0 {
        return true;
    }
    let Some(ra) = graph.relation(a) else {
        return false;
    };
    let Some(rb) = graph.relation(b) else {
        return false;
    };
    if let Some(sa) = ra.kind.as_subquery_alias() {
        if let Some(sb) = rb.kind.as_subquery_alias() {
            stack.push(EquivTask::Rel(sa.input, sb.input));
        } else {
            stack.push(EquivTask::Rel(sa.input, b));
        }
        return true;
    }
    if let Some(sb) = rb.kind.as_subquery_alias() {
        stack.push(EquivTask::Rel(a, sb.input));
        return true;
    }
    match &ra.kind {
        RelationKind::Distinct(da) => {
            let Some(db) = rb.kind.as_distinct() else {
                return false;
            };
            stack.push(EquivTask::Rel(da.input, db.input));
            match (&da.on_exprs, &db.on_exprs) {
                (None, None) => true,
                (Some(ea), Some(eb)) => {
                    push_expr_slice_pairs(ea.as_slice(), eb.as_slice(), true, stack)
                }
                _ => false,
            }
        }
        RelationKind::Aggregate(aa) => {
            let Some(ab) = rb.kind.as_aggregate() else {
                return false;
            };
            if aa.with_grouping_expressions != ab.with_grouping_expressions
                || aa.having.is_some()
                || ab.having.is_some()
            {
                return false;
            }
            stack.push(EquivTask::Rel(aa.input, ab.input));
            push_expr_slice_pairs(aa.grouping.as_slice(), ab.grouping.as_slice(), true, stack)
                && push_expr_slice_pairs(
                    aa.aggregates.as_slice(),
                    ab.aggregates.as_slice(),
                    true,
                    stack,
                )
        }
        RelationKind::Values(va) => {
            let Some(vb) = rb.kind.as_values() else {
                return false;
            };
            push_values_row_pairs(va.rows.as_slice(), vb.rows.as_slice(), stack)
        }
        RelationKind::Scan(sa) => {
            let Some(sb) = rb.kind.as_scan() else {
                return false;
            };
            sa.source == sb.source
        }
        RelationKind::Filter(fa) => {
            let Some(fb) = rb.kind.as_filter() else {
                return false;
            };
            stack.push(EquivTask::Rel(fa.input, fb.input));
            stack.push(EquivTask::Expr(fa.predicate, fb.predicate, true));
            true
        }
        RelationKind::Project(pa) => {
            let Some(pb) = rb.kind.as_project() else {
                return false;
            };
            stack.push(EquivTask::Rel(pa.input, pb.input));
            push_select_item_pairs(pa.items.as_slice(), pb.items.as_slice(), stack)
        }
        RelationKind::Join(ja) => {
            let Some(jb) = rb.kind.as_join() else {
                return false;
            };
            if ja.kind != jb.kind {
                return false;
            }
            stack.push(EquivTask::Rel(ja.left, jb.left));
            stack.push(EquivTask::Rel(ja.right, jb.right));
            push_join_cond_pairs(&ja.condition, &jb.condition, stack)
        }
        RelationKind::Empty(ea) => {
            let Some(eb) = rb.kind.as_empty() else {
                return false;
            };
            ea.produce_one_row == eb.produce_one_row
        }
        _ => false,
    }
}

fn step_expr_equiv(
    graph: &PlanGraph,
    a_id: ExpressionId,
    b_id: ExpressionId,
    inside_subquery: bool,
    stack: &mut Vec<EquivTask>,
) -> bool {
    let a = strip_alias_expr(graph, a_id);
    let b = strip_alias_expr(graph, b_id);
    if a.0 == b.0 {
        return true;
    }
    let Some(ea) = graph.expression(a) else {
        return false;
    };
    let Some(eb) = graph.expression(b) else {
        return false;
    };
    match &ea.kind {
        ExpressionKind::Literal(la) => {
            let Some(lb) = eb.kind.as_literal() else {
                return false;
            };
            la.data_type == lb.data_type && literal_values_equal(graph, la.value, lb.value)
        }
        ExpressionKind::OuterReference { attribute: aa } => {
            let Some(ab) = eb.kind.as_outer_reference() else {
                return false;
            };
            aa.0 == ab.0
        }
        ExpressionKind::Column(ColumnReference::Resolved(aa)) => {
            let Some(ColumnReference::Resolved(ab)) = eb.kind.as_column() else {
                return false;
            };
            if !inside_subquery {
                aa.0 == ab.0
            } else {
                match (&ea.field, &eb.field) {
                    (Deferred::Ready(fa), Deferred::Ready(fb)) => {
                        fa.name == fb.name && fa.data_type == fb.data_type
                    }
                    _ => aa.0 == ab.0,
                }
            }
        }
        ExpressionKind::Unary {
            operator: oa,
            expression: xa,
        } => {
            let Some((ob, xb)) = eb.kind.as_unary() else {
                return false;
            };
            if *oa == ob {
                stack.push(EquivTask::Expr(*xa, xb, inside_subquery));
                true
            } else {
                false
            }
        }
        ExpressionKind::Binary {
            operator: oa,
            left: la,
            right: ra,
        } => {
            let Some((ob, lb, rb)) = eb.kind.as_binary() else {
                return false;
            };
            if *oa == ob {
                stack.push(EquivTask::Expr(*la, lb, inside_subquery));
                stack.push(EquivTask::Expr(*ra, rb, inside_subquery));
                true
            } else {
                false
            }
        }
        ExpressionKind::Cast(ca) => {
            let Some(cb) = eb.kind.as_cast() else {
                return false;
            };
            if ca.target_type == cb.target_type && ca.is_try == cb.is_try {
                stack.push(EquivTask::Expr(
                    ca.expression,
                    cb.expression,
                    inside_subquery,
                ));
                true
            } else {
                false
            }
        }
        ExpressionKind::InSubquery {
            expression: la,
            subquery: sa,
            negated: na,
        } => {
            let Some((lb, sb, nb)) = eb.kind.as_in_subquery() else {
                return false;
            };
            if *na == nb
                && subquery_has_only_outer_only_corr_filters(graph, *sa)
                && subquery_has_only_outer_only_corr_filters(graph, sb)
            {
                stack.push(EquivTask::Expr(*la, lb, inside_subquery));
                stack.push(EquivTask::Rel(*sa, sb));
                true
            } else {
                false
            }
        }
        _ => false,
    }
}

fn exprs_membership_equiv(graph: &PlanGraph, a_id: ExpressionId, b_id: ExpressionId) -> bool {
    let mut stack = vec![EquivTask::Expr(a_id, b_id, false)];
    let mut active_exprs = vec![false; graph.expressions().len()];
    let mut active_rels = vec![false; graph.relations().len()];
    let mut matched = true;
    while matched {
        match stack.pop() {
            Some(EquivTask::ExitExpr(ea)) => {
                let idx = ea.0 as usize;
                if idx < active_exprs.len() {
                    active_exprs[idx] = false;
                }
            }
            Some(EquivTask::ExitRel(ra)) => {
                let idx = ra.0 as usize;
                if idx < active_rels.len() {
                    active_rels[idx] = false;
                }
            }
            Some(EquivTask::Expr(ea, eb, inside)) => {
                let idx = ea.0 as usize;
                if idx >= active_exprs.len() || active_exprs[idx] {
                    matched = false;
                } else {
                    active_exprs[idx] = true;
                    stack.push(EquivTask::ExitExpr(ea));
                    if !step_expr_equiv(graph, ea, eb, inside, &mut stack) {
                        matched = false;
                    }
                }
            }
            Some(EquivTask::Rel(ra, rb)) => {
                let idx = ra.0 as usize;
                if idx >= active_rels.len() || active_rels[idx] {
                    matched = false;
                } else {
                    active_rels[idx] = true;
                    stack.push(EquivTask::ExitRel(ra));
                    if !step_rel_equiv(graph, ra, rb, &mut stack) {
                        matched = false;
                    }
                }
            }
            None => {
                break;
            }
        }
    }
    matched
}

fn literal_values_equal(
    graph: &PlanGraph,
    a: Option<sail_plan_core::graph::ValueId>,
    b: Option<sail_plan_core::graph::ValueId>,
) -> bool {
    match (a, b) {
        (None, None) => true,
        (Some(va), Some(vb)) => match (graph.value(va), graph.value(vb)) {
            (Some(x), Some(y)) => x == y,
            _ => false,
        },
        _ => false,
    }
}

fn all_case_branches_equiv(
    graph: &PlanGraph,
    branches: &[(ExpressionId, ExpressionId)],
    fallback: ExpressionId,
) -> bool {
    if !expressions_contain_in_subquery(graph, &[fallback]) {
        return false;
    }
    let mut ok = true;
    let mut i = 0usize;
    while i < branches.len() && ok {
        let (cond, val) = branches[i];
        if !expr_is_non_volatile(graph, cond) || !exprs_membership_equiv(graph, val, fallback) {
            ok = false;
        }
        i += 1;
    }
    ok
}

fn simplify_case_in_expr(
    graph: &mut PlanGraph,
    when_then: &[(ExpressionId, ExpressionId)],
    else_expr: Option<ExpressionId>,
    field: Field,
    properties: Deferred<ExpressionProperties>,
    origin: Origin,
) -> PlanResult<ExpressionId> {
    let mut branches: Vec<(ExpressionId, ExpressionId)> = Vec::new();
    let mut fallback = else_expr;
    let mut i = 0usize;
    let mut stopped = false;
    while i < when_then.len() && !stopped {
        let (cond, val) = when_then[i];
        match fold_simple_const(graph, cond) {
            FoldedConst::Bool(true) => {
                if branches.is_empty() {
                    fallback = Some(val);
                } else {
                    branches.push((cond, val));
                    fallback = None;
                }
                stopped = true;
            }
            FoldedConst::Bool(false) | FoldedConst::Null => {}
            FoldedConst::Unknown => {
                branches.push((cond, val));
            }
        }
        i += 1;
    }
    if let Some(val) = fallback
        && is_expr_boolean(graph, val)
    {
        if branches.is_empty() {
            return Ok(val);
        }
        if all_case_branches_equiv(graph, branches.as_slice(), val) {
            return Ok(val);
        }
    }
    graph.add_expression(Expression {
        kind: ExpressionKind::Case(CaseExpression {
            operand: None,
            when_then: branches,
            else_expr: fallback,
        }),
        field: Deferred::Ready(field),
        properties,
        origin,
    })
}

struct SimplifyInPredicateRewriter {
    boolean_type: DataTypeId,
}

fn map_case_when_then(
    when_then: &[(ExpressionId, ExpressionId)],
    mapped: &[Option<ExpressionId>],
    origin: Origin,
) -> PlanResult<Vec<(ExpressionId, ExpressionId)>> {
    let mut out = Vec::with_capacity(when_then.len());
    let mut i = 0usize;
    while i < when_then.len() {
        let (w, t) = when_then[i];
        let mw = sail_plan_core::rewrite::require_mapped_expression(mapped, w, origin)?;
        let mt = sail_plan_core::rewrite::require_mapped_expression(mapped, t, origin)?;
        out.push((mw, mt));
        i += 1;
    }
    Ok(out)
}

fn map_call_arguments(
    arguments: &[CallArgument],
    mapped: &[Option<ExpressionId>],
    origin: Origin,
) -> PlanResult<Vec<CallArgument>> {
    let mut out = Vec::with_capacity(arguments.len());
    let mut i = 0usize;
    while i < arguments.len() {
        let arg_expr = sail_plan_core::rewrite::require_mapped_expression(
            mapped,
            arguments[i].expression,
            origin,
        )?;
        out.push(CallArgument {
            name: arguments[i].name,
            expression: arg_expr,
        });
        i += 1;
    }
    Ok(out)
}

fn find_single_non_null_coalesce_arg(
    graph: &PlanGraph,
    mapped_args: &[CallArgument],
) -> Option<ExpressionId> {
    let mut single: Option<ExpressionId> = None;
    let mut multi = false;
    let mut k = 0usize;
    while k < mapped_args.len() && !multi {
        let a = mapped_args[k].expression;
        if !matches!(fold_simple_const(graph, a), FoldedConst::Null) {
            if single.is_some() {
                multi = true;
            } else {
                single = Some(a);
            }
        }
        k += 1;
    }
    if !multi { single } else { None }
}

fn simplify_in_case_arm(
    graph: &mut PlanGraph,
    case: CaseExpression,
    mapped: &[Option<ExpressionId>],
    field: Field,
    properties: Deferred<ExpressionProperties>,
    origin: Origin,
) -> PlanResult<ExpressionId> {
    let mapped_wt = map_case_when_then(case.when_then.as_slice(), mapped, origin)?;
    let mapped_else = match case.else_expr {
        Some(e) => Some(sail_plan_core::rewrite::require_mapped_expression(
            mapped, e, origin,
        )?),
        None => None,
    };
    if expressions_contain_in_subquery_case(mapped_wt.as_slice(), mapped_else, graph) {
        simplify_case_in_expr(
            graph,
            mapped_wt.as_slice(),
            mapped_else,
            field,
            properties,
            origin,
        )
    } else {
        graph.add_expression(Expression {
            kind: ExpressionKind::Case(CaseExpression {
                operand: None,
                when_then: mapped_wt,
                else_expr: mapped_else,
            }),
            field: Deferred::Ready(field),
            properties,
            origin,
        })
    }
}

fn simplify_in_function_call_arm(
    graph: &mut PlanGraph,
    call: FunctionCall,
    mapped: &[Option<ExpressionId>],
    field: Field,
    properties: Deferred<ExpressionProperties>,
    origin: Origin,
) -> PlanResult<ExpressionId> {
    let mapped_args = map_call_arguments(call.arguments.as_slice(), mapped, origin)?;
    if is_if_function_call(graph, &call.function) && mapped_args.len() == 3 {
        let cond = mapped_args[0].expression;
        let then_e = mapped_args[1].expression;
        let else_e = mapped_args[2].expression;
        if expressions_contain_in_subquery(graph, &[then_e, else_e]) {
            return simplify_case_in_expr(
                graph,
                &[(cond, then_e)],
                Some(else_e),
                field,
                properties,
                origin,
            );
        }
    }
    if is_coalesce_function_call(graph, &call.function)
        && let Some(val) = find_single_non_null_coalesce_arg(graph, mapped_args.as_slice())
        && is_expr_boolean(graph, val)
        && expressions_contain_in_subquery(graph, &[val])
    {
        return Ok(val);
    }
    graph.add_expression(Expression {
        kind: ExpressionKind::FunctionCall(FunctionCall {
            site: call.site,
            function: call.function,
            arguments: mapped_args,
            argument_constants: call.argument_constants,
            is_distinct: call.is_distinct,
            ignore_nulls: call.ignore_nulls,
            filter: call.filter,
            order_by: call.order_by,
        }),
        field: Deferred::Ready(field),
        properties,
        origin,
    })
}

impl ExpressionRewriter for SimplifyInPredicateRewriter {
    fn rewrite(
        &mut self,
        graph: &mut PlanGraph,
        _id: ExpressionId,
        expression: Expression,
        mapped: &[Option<ExpressionId>],
    ) -> PlanResult<ExpressionId> {
        let origin = expression.origin;
        let field = match &expression.field {
            Deferred::Ready(f) => f.clone(),
            Deferred::Pending(_) => return rebuild_analyzed_expression(graph, expression, mapped),
        };
        let properties = expression.properties;
        match expression.kind {
            ExpressionKind::Alias(alias) => {
                let child = sail_plan_core::rewrite::require_mapped_expression(
                    mapped,
                    alias.expression,
                    origin,
                )?;
                if is_expr_boolean(graph, child) {
                    Ok(child)
                } else {
                    rebuild_analyzed_expression(
                        graph,
                        Expression {
                            kind: ExpressionKind::Alias(alias),
                            field: Deferred::Ready(field),
                            properties,
                            origin,
                        },
                        mapped,
                    )
                }
            }
            ExpressionKind::Cast(cast) => {
                let child = sail_plan_core::rewrite::require_mapped_expression(
                    mapped,
                    cast.expression,
                    origin,
                )?;
                if is_boolean_data_type(graph, cast.target_type)
                    && is_expr_boolean(graph, child)
                    && expressions_contain_in_subquery(graph, &[child])
                {
                    Ok(child)
                } else {
                    graph.add_expression(Expression {
                        kind: ExpressionKind::Cast(CastExpression {
                            expression: child,
                            target_type: cast.target_type,
                            naming: cast.naming,
                            is_try: cast.is_try,
                        }),
                        field: Deferred::Ready(field),
                        properties,
                        origin,
                    })
                }
            }
            ExpressionKind::Binary {
                operator,
                left,
                right,
            } => {
                let left =
                    sail_plan_core::rewrite::require_mapped_expression(mapped, left, origin)?;
                let right =
                    sail_plan_core::rewrite::require_mapped_expression(mapped, right, origin)?;
                if matches!(operator, BinaryOperator::Equal | BinaryOperator::NotEqual)
                    && expressions_contain_in_subquery(graph, &[left, right])
                {
                    if is_expr_boolean(graph, left)
                        && let FoldedConst::Bool(val) = fold_simple_const(graph, right)
                    {
                        let negate = val == (operator == BinaryOperator::NotEqual);
                        return wrap_optional_not(graph, left, negate, self.boolean_type, origin);
                    }
                    if is_expr_boolean(graph, right)
                        && let FoldedConst::Bool(val) = fold_simple_const(graph, left)
                    {
                        let negate = val == (operator == BinaryOperator::NotEqual);
                        return wrap_optional_not(graph, right, negate, self.boolean_type, origin);
                    }
                }
                graph.add_expression(Expression {
                    kind: ExpressionKind::Binary {
                        operator,
                        left,
                        right,
                    },
                    field: Deferred::Ready(field),
                    properties,
                    origin,
                })
            }
            ExpressionKind::Case(case) if case.operand.is_none() => {
                simplify_in_case_arm(graph, case, mapped, field, properties, origin)
            }
            ExpressionKind::FunctionCall(call) => {
                simplify_in_function_call_arm(graph, call, mapped, field, properties, origin)
            }
            other => rebuild_analyzed_expression(
                graph,
                Expression {
                    kind: other,
                    field: Deferred::Ready(field),
                    properties,
                    origin,
                },
                mapped,
            ),
        }
    }
}

fn expressions_contain_in_subquery_case(
    when_then: &[(ExpressionId, ExpressionId)],
    else_expr: Option<ExpressionId>,
    graph: &PlanGraph,
) -> bool {
    let mut roots = Vec::with_capacity(when_then.len() + 1);
    let mut i = 0usize;
    while i < when_then.len() {
        roots.push(when_then[i].1);
        i += 1;
    }
    if let Some(e) = else_expr {
        roots.push(e);
    }
    expressions_contain_in_subquery(graph, roots.as_slice())
}

fn wrap_optional_not(
    graph: &mut PlanGraph,
    expr: ExpressionId,
    negate: bool,
    boolean_type: DataTypeId,
    origin: Origin,
) -> PlanResult<ExpressionId> {
    if !negate {
        return Ok(expr);
    }
    let name = graph.intern_symbol("not")?;
    let nullable = graph.expression_field(expr).is_none_or(|f| f.nullable);
    graph.add_expression(Expression {
        kind: ExpressionKind::Unary {
            operator: UnaryOperator::Not,
            expression: expr,
        },
        field: Deferred::Ready(Field::new(name, boolean_type, nullable)),
        properties: Deferred::Ready(ExpressionProperties::pure_total()),
        origin,
    })
}

fn simplify_in_predicate_expr(
    graph: &mut PlanGraph,
    root: ExpressionId,
    boolean_type: DataTypeId,
    _origin: Origin,
) -> PlanResult<ExpressionId> {
    let mut rewriter = SimplifyInPredicateRewriter { boolean_type };
    rewrite_expression(graph, root, false, &mut rewriter)
}

enum PushNotTask {
    Eval {
        id: ExpressionId,
        negate: bool,
    },
    Exit(ExpressionId),
    BuildBinary {
        orig_id: ExpressionId,
        orig_left: ExpressionId,
        orig_right: ExpressionId,
        operator: BinaryOperator,
        field: Deferred<Field>,
        properties: Deferred<ExpressionProperties>,
        origin: Origin,
        force_new: bool,
    },
}

fn push_not_into_in_subquery_expr(
    graph: &mut PlanGraph,
    root: ExpressionId,
    boolean_type: DataTypeId,
    and_name: SymbolId,
    origin: Origin,
) -> PlanResult<ExpressionId> {
    let mut stack = vec![PushNotTask::Eval {
        id: root,
        negate: false,
    }];
    let mut results: Vec<ExpressionId> = Vec::new();
    let mut active = vec![false; graph.expressions().len()];
    while let Some(task) = stack.pop() {
        match task {
            PushNotTask::Exit(id) => {
                let idx = id.0 as usize;
                if idx < active.len() {
                    active[idx] = false;
                }
            }
            PushNotTask::BuildBinary {
                orig_id,
                orig_left,
                orig_right,
                operator,
                field,
                properties,
                origin: expr_origin,
                force_new,
            } => {
                let Some(nr) = results.pop() else {
                    return Err(PlanError::InvalidGraph { origin });
                };
                let Some(nl) = results.pop() else {
                    return Err(PlanError::InvalidGraph { origin });
                };
                if !force_new && nl.0 == orig_left.0 && nr.0 == orig_right.0 {
                    results.push(orig_id);
                } else {
                    let built = graph.add_expression(Expression {
                        kind: ExpressionKind::Binary {
                            operator,
                            left: nl,
                            right: nr,
                        },
                        field,
                        properties,
                        origin: expr_origin,
                    })?;
                    results.push(built);
                }
            }
            PushNotTask::Eval { id, negate } => {
                step_push_not_eval(
                    graph,
                    id,
                    negate,
                    boolean_type,
                    and_name,
                    origin,
                    active.as_mut_slice(),
                    &mut stack,
                    &mut results,
                )?;
            }
        }
    }
    results.pop().ok_or(PlanError::InvalidGraph { origin })
}

#[expect(clippy::too_many_arguments)]
fn step_push_not_eval(
    graph: &mut PlanGraph,
    id: ExpressionId,
    negate: bool,
    boolean_type: DataTypeId,
    and_name: SymbolId,
    origin: Origin,
    active: &mut [bool],
    stack: &mut Vec<PushNotTask>,
    results: &mut Vec<ExpressionId>,
) -> PlanResult<()> {
    if !expressions_contain_in_subquery(graph, &[id]) {
        let out = if negate {
            wrap_optional_not(graph, id, true, boolean_type, origin)?
        } else {
            id
        };
        results.push(out);
        return Ok(());
    }
    let idx = id.0 as usize;
    if idx >= active.len() || active[idx] {
        let out = if negate {
            wrap_optional_not(graph, id, true, boolean_type, origin)?
        } else {
            id
        };
        results.push(out);
        return Ok(());
    }
    active[idx] = true;
    stack.push(PushNotTask::Exit(id));
    let expr = graph.require_expression(id, origin)?.clone();
    match expr.kind {
        ExpressionKind::Unary {
            operator: UnaryOperator::Not,
            expression: inner_id,
        } => {
            stack.push(PushNotTask::Eval {
                id: inner_id,
                negate: !negate,
            });
        }
        ExpressionKind::InSubquery {
            expression,
            subquery,
            negated,
        } => {
            if negate {
                let flipped = graph.add_expression(Expression {
                    kind: ExpressionKind::InSubquery {
                        expression,
                        subquery,
                        negated: !negated,
                    },
                    field: expr.field,
                    properties: expr.properties,
                    origin: expr.origin,
                })?;
                results.push(flipped);
            } else {
                results.push(id);
            }
        }
        ExpressionKind::Binary {
            operator: BinaryOperator::Or,
            left,
            right,
        } if negate => {
            stack.push(PushNotTask::BuildBinary {
                orig_id: id,
                orig_left: left,
                orig_right: right,
                operator: BinaryOperator::And,
                field: Deferred::Ready(Field::new(and_name, boolean_type, true)),
                properties: Deferred::Ready(ExpressionProperties::pure_total()),
                origin,
                force_new: true,
            });
            stack.push(PushNotTask::Eval {
                id: right,
                negate: true,
            });
            stack.push(PushNotTask::Eval {
                id: left,
                negate: true,
            });
        }
        ExpressionKind::Binary {
            operator: BinaryOperator::And,
            left,
            right,
        } if negate => {
            let or_name = graph.intern_symbol("or")?;
            stack.push(PushNotTask::BuildBinary {
                orig_id: id,
                orig_left: left,
                orig_right: right,
                operator: BinaryOperator::Or,
                field: Deferred::Ready(Field::new(or_name, boolean_type, true)),
                properties: Deferred::Ready(ExpressionProperties::pure_total()),
                origin,
                force_new: true,
            });
            stack.push(PushNotTask::Eval {
                id: right,
                negate: true,
            });
            stack.push(PushNotTask::Eval {
                id: left,
                negate: true,
            });
        }
        ExpressionKind::Binary {
            operator,
            left,
            right,
        } if !negate => {
            stack.push(PushNotTask::BuildBinary {
                orig_id: id,
                orig_left: left,
                orig_right: right,
                operator,
                field: expr.field,
                properties: expr.properties,
                origin: expr.origin,
                force_new: false,
            });
            stack.push(PushNotTask::Eval {
                id: right,
                negate: false,
            });
            stack.push(PushNotTask::Eval {
                id: left,
                negate: false,
            });
        }
        _ => {
            let out = if negate {
                wrap_optional_not(graph, id, true, boolean_type, origin)?
            } else {
                id
            };
            results.push(out);
        }
    }
    Ok(())
}

fn grouping_set_has_empty_and_non_empty(
    graph: &PlanGraph,
    grouping: &[ExpressionId],
) -> (bool, bool, usize) {
    if grouping.is_empty() {
        return (false, false, 0);
    }
    let mut all_have_empty = true;
    let mut any_non_empty = false;
    let mut i = 0usize;
    while i < grouping.len() {
        match agg_grouping_set_clone(graph, grouping[i]) {
            Some(GroupingSetExpr::Rollup(items)) | Some(GroupingSetExpr::Cube(items)) => {
                if !items.is_empty() {
                    any_non_empty = true;
                }
            }
            Some(GroupingSetExpr::GroupingSets(sets)) => {
                let mut has_empty = false;
                let mut s = 0usize;
                while s < sets.len() {
                    if sets[s].is_empty() {
                        has_empty = true;
                    } else {
                        any_non_empty = true;
                    }
                    s += 1;
                }
                if !has_empty {
                    all_have_empty = false;
                }
            }
            None => {
                all_have_empty = false;
            }
        }
        i += 1;
    }
    if !all_have_empty {
        return (false, false, 0);
    }
    let flat = flatten_agg_grouping(graph, grouping);
    (true, any_non_empty, flat.len())
}

fn wrapper_has_empty_grouping_set(graph: &PlanGraph, wrapper: &OuterFilterWrapper) -> bool {
    match wrapper {
        OuterFilterWrapper::Aggregate(agg, _, _) => {
            let (has_empty, _, _) =
                grouping_set_has_empty_and_non_empty(graph, agg.grouping.as_slice());
            has_empty
        }
        _ => false,
    }
}

fn wrappers_have_empty_grouping_set(graph: &PlanGraph, wrappers: &[OuterFilterWrapper]) -> bool {
    // `wrappers` is ordered outermost-first; inspect from innermost upward so we only seed
    // when the innermost Aggregate (which directly sees `present_attr`) has an empty set.
    let mut i = wrappers.len();
    while i > 0 {
        i -= 1;
        if matches!(wrappers[i], OuterFilterWrapper::Aggregate(_, _, _)) {
            return wrapper_has_empty_grouping_set(graph, &wrappers[i]);
        }
    }
    false
}

fn wrappers_have_generate(wrappers: &[OuterFilterWrapper]) -> bool {
    let mut i = 0usize;
    while i < wrappers.len() {
        if matches!(wrappers[i], OuterFilterWrapper::Generate(_, _, _)) {
            return true;
        }
        i += 1;
    }
    false
}

#[expect(clippy::match_like_matches_macro)]
fn is_utf8_type_id(graph: &PlanGraph, dt_id: DataTypeId) -> bool {
    match graph.data_type(dt_id) {
        Some(DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View) => true,
        _ => false,
    }
}

#[expect(clippy::match_like_matches_macro)]
fn is_int_or_bool_type_id(graph: &PlanGraph, dt_id: DataTypeId) -> bool {
    match graph.data_type(dt_id) {
        Some(
            DataType::Boolean
            | DataType::Int8
            | DataType::Int16
            | DataType::Int32
            | DataType::Int64,
        ) => true,
        _ => false,
    }
}

fn expr_is_direct_or_injective_cast_to_string(graph: &PlanGraph, id: ExpressionId) -> bool {
    let Some(e) = graph.expression(id) else {
        return false;
    };
    match &e.kind {
        ExpressionKind::Column(_) | ExpressionKind::OuterReference { .. } => true,
        ExpressionKind::Cast(cast) => {
            if !is_utf8_type_id(graph, cast.target_type) {
                return false;
            }
            match graph.expression_field(cast.expression) {
                Some(f) => is_int_or_bool_type_id(graph, f.data_type),
                None => false,
            }
        }
        _ => false,
    }
}

fn outer_conj_has_direct_or_injective_eq(graph: &PlanGraph, outer_conj: &[ExpressionId]) -> bool {
    let mut i = 0usize;
    while i < outer_conj.len() {
        if let Some(expr) = graph.expression(outer_conj[i])
            && let ExpressionKind::Binary {
                operator: BinaryOperator::Equal | BinaryOperator::IsNotDistinctFrom,
                left,
                right,
            } = expr.kind
            && expr_is_direct_or_injective_cast_to_string(graph, left)
            && expr_is_direct_or_injective_cast_to_string(graph, right)
        {
            return true;
        }
        i += 1;
    }
    false
}

fn collect_outer_ref_attributes(
    graph: &PlanGraph,
    exprs: &[ExpressionId],
    left_schema: &RelationSchema,
) -> Vec<Attribute> {
    struct CollectOuterAttrsVisitor<'a> {
        left_schema: &'a RelationSchema,
        out: Vec<Attribute>,
    }
    impl sail_plan_core::rewrite::ExpressionVisitor for CollectOuterAttrsVisitor<'_> {
        fn visit(
            &mut self,
            _graph: &PlanGraph,
            _id: ExpressionId,
            expr: &Expression,
        ) -> PlanResult<sail_plan_core::rewrite::WalkControl> {
            if let ExpressionKind::OuterReference { attribute } = expr.kind {
                let already = attrs_contain_id(self.out.as_slice(), attribute);
                if !already && let Some(attr) = self.left_schema.find_attribute(attribute).cloned()
                {
                    self.out.push(attr);
                }
                return Ok(sail_plan_core::rewrite::WalkControl::SkipChildren);
            }
            Ok(sail_plan_core::rewrite::WalkControl::Continue)
        }
    }
    let mut visitor = CollectOuterAttrsVisitor {
        left_schema,
        out: Vec::new(),
    };
    let _ = sail_plan_core::rewrite::walk_expressions_unique(graph, exprs, &mut visitor);
    visitor.out
}

fn attrs_contain_id(attrs: &[Attribute], target: AttributeId) -> bool {
    let mut found = false;
    let mut i = 0usize;
    while i < attrs.len() && !found {
        if attrs[i].id.0 == target.0 {
            found = true;
        }
        i += 1;
    }
    found
}

struct OuterRefRemapRewriter<'a> {
    mapping: &'a [(AttributeId, AttributeId)],
}

impl ExpressionRewriter for OuterRefRemapRewriter<'_> {
    fn rewrite(
        &mut self,
        graph: &mut PlanGraph,
        _id: ExpressionId,
        expression: Expression,
        mapped: &[Option<ExpressionId>],
    ) -> PlanResult<ExpressionId> {
        let origin = expression.origin;
        if let ExpressionKind::OuterReference { attribute } = expression.kind
            && let Some(target_id) = lookup_attr_mapping(self.mapping, attribute)
        {
            return graph.add_expression(Expression {
                kind: ExpressionKind::Column(ColumnReference::Resolved(target_id)),
                field: expression.field,
                properties: expression.properties,
                origin,
            });
        }
        rebuild_analyzed_expression(graph, expression, mapped)
    }
}

fn lookup_attr_mapping(
    mapping: &[(AttributeId, AttributeId)],
    target: AttributeId,
) -> Option<AttributeId> {
    let mut found = None;
    let mut i = 0usize;
    while i < mapping.len() && found.is_none() {
        if mapping[i].0.0 == target.0 {
            found = Some(mapping[i].1);
        }
        i += 1;
    }
    found
}

fn is_count_star_call(graph: &PlanGraph, expr_id: ExpressionId) -> bool {
    let Some(expr) = graph.expression(expr_id) else {
        return false;
    };
    let ExpressionKind::FunctionCall(call) = &expr.kind else {
        return false;
    };
    if call.is_distinct || !is_count_aggregate_expr(graph, expr_id) {
        return false;
    }
    if call.arguments.is_empty() {
        return true;
    }
    if call.arguments.len() == 1
        && let Some(arg_expr) = graph.expression(call.arguments[0].expression)
        && let ExpressionKind::Literal(tv) = &arg_expr.kind
        && tv.value.is_some()
    {
        return true;
    }
    false
}

fn rewrite_count_star_to_present_col(
    graph: &mut PlanGraph,
    agg_exprs: Vec<ExpressionId>,
    present_col: ExpressionId,
    origin: Origin,
) -> PlanResult<Vec<ExpressionId>> {
    let mut out = Vec::with_capacity(agg_exprs.len());
    let mut i = 0usize;
    while i < agg_exprs.len() {
        let expr_id = agg_exprs[i];
        if is_count_star_call(graph, expr_id) {
            let expr = graph.require_expression(expr_id, origin)?.clone();
            if let ExpressionKind::FunctionCall(mut call) = expr.kind {
                call.arguments = vec![CallArgument {
                    name: None,
                    expression: present_col,
                }];
                let new_expr = graph.add_expression(Expression {
                    kind: ExpressionKind::FunctionCall(call),
                    field: expr.field,
                    properties: expr.properties,
                    origin: expr.origin,
                })?;
                out.push(new_expr);
            } else {
                out.push(expr_id);
            }
        } else {
            out.push(expr_id);
        }
        i += 1;
    }
    Ok(out)
}

fn build_present_count_and_gid_exprs(
    graph: &mut PlanGraph,
    prepared: &PreparedSubqueryFunctions,
    present_col: ExpressionId,
    origin: Origin,
) -> PlanResult<(ExpressionId, Attribute, ExpressionId, Attribute)> {
    let cnt_sym = graph.intern_symbol("__sail_domain_present_cnt")?;
    let (cnt_expr, cnt_type, cnt_nullable) = add_prepared_system_call(
        graph,
        prepared,
        SubqueryPreparedCallKind::CountBoolean,
        vec![CallArgument {
            name: None,
            expression: present_col,
        }],
        cnt_sym,
        &DataType::Int64,
        false,
        origin,
    )?;
    let cnt_attr = Attribute {
        id: graph.allocate_attribute_id()?,
        field: Field::new(cnt_sym, cnt_type, cnt_nullable),
    };

    let gid_sym = graph.intern_symbol("__sail_domain_empty_gid")?;
    let (gid_expr, gid_type, gid_nullable) = add_prepared_system_call(
        graph,
        prepared,
        SubqueryPreparedCallKind::GroupingId,
        Vec::new(),
        gid_sym,
        &DataType::Int64,
        false,
        origin,
    )?;
    let gid_attr = Attribute {
        id: graph.allocate_attribute_id()?,
        field: Field::new(gid_sym, gid_type, gid_nullable),
    };
    Ok((cnt_expr, cnt_attr, gid_expr, gid_attr))
}

fn add_prepared_system_call(
    graph: &mut PlanGraph,
    prepared: &PreparedSubqueryFunctions,
    kind: SubqueryPreparedCallKind,
    arguments: Vec<CallArgument>,
    field_name: SymbolId,
    expected_return_type: &DataType,
    expected_nullable: bool,
    origin: Origin,
) -> PlanResult<(ExpressionId, DataTypeId, bool)> {
    let Some(entry) = prepared.find(kind) else {
        return Err(PlanError::ConstraintViolation { origin });
    };
    let imported = graph.import_external_function_binding(&entry.binding, origin)?;
    let actual_return_type = graph.data_type(imported.return_field.data_type);
    if actual_return_type != Some(expected_return_type) {
        return Err(PlanError::TypeMismatch { origin });
    }
    if !expected_nullable && imported.return_field.nullable {
        return Err(PlanError::TypeMismatch { origin });
    }
    let coerced_arguments =
        apply_prepared_argument_coercions(graph, arguments, imported.coercions.as_slice(), origin)?;
    let site = graph.allocate_site_id()?;
    let return_type = imported.return_field.data_type;
    let return_nullable = imported.return_field.nullable;
    let expr_id = graph.add_expression(Expression {
        kind: ExpressionKind::FunctionCall(FunctionCall {
            site,
            function: Deferred::Ready(imported.function_id),
            arguments: coerced_arguments,
            argument_constants: imported.argument_constants,
            is_distinct: false,
            ignore_nulls: None,
            filter: None,
            order_by: Vec::new(),
        }),
        field: Deferred::Ready(Field::new(field_name, return_type, return_nullable)),
        properties: Deferred::Ready(imported.properties),
        origin,
    })?;
    Ok((expr_id, return_type, return_nullable))
}

fn read_prepared_arg_meta(
    graph: &PlanGraph,
    arg_expr: ExpressionId,
    default_name: SymbolId,
) -> (SymbolId, bool, ExpressionProperties) {
    match graph.expression(arg_expr) {
        Some(expr) => {
            let (name, nullable) = match &expr.field {
                Deferred::Ready(f) => (f.name, f.nullable),
                Deferred::Pending(_) => (default_name, true),
            };
            let props = match expr.properties {
                Deferred::Ready(p) => p,
                Deferred::Pending(_) => ExpressionProperties::pure_total(),
            };
            (name, nullable, props)
        }
        None => (default_name, true, ExpressionProperties::pure_total()),
    }
}

fn coerce_prepared_argument(
    graph: &mut PlanGraph,
    arg_expr: ExpressionId,
    target_type: Option<DataTypeId>,
    default_name: SymbolId,
    ansi: bool,
    origin: Origin,
) -> PlanResult<ExpressionId> {
    match target_type {
        Some(target_type) => {
            let (arg_name_sym, arg_nullable, arg_props) =
                read_prepared_arg_meta(graph, arg_expr, default_name);
            graph.add_expression(Expression {
                kind: ExpressionKind::Cast(CastExpression {
                    expression: arg_expr,
                    target_type,
                    is_try: false,
                    naming: CastNaming::Cast,
                }),
                field: Deferred::Ready(Field::new(arg_name_sym, target_type, arg_nullable)),
                properties: Deferred::Ready(ExpressionProperties {
                    volatile: arg_props.volatile,
                    fallible: arg_props.fallible || ansi,
                    constant: arg_props.constant,
                }),
                origin,
            })
        }
        None => Ok(arg_expr),
    }
}

fn apply_prepared_argument_coercions(
    graph: &mut PlanGraph,
    arguments: Vec<CallArgument>,
    coercions: &[Option<DataTypeId>],
    origin: Origin,
) -> PlanResult<Vec<CallArgument>> {
    if coercions.is_empty() {
        return Ok(arguments);
    }
    let default_name = graph.intern_symbol("cast")?;
    let ansi = graph.context().semantic.ansi_mode;
    let mut out = Vec::with_capacity(arguments.len());
    let mut i = 0usize;
    while i < arguments.len() {
        let arg_name = arguments[i].name;
        let arg_expr = arguments[i].expression;
        let target_type = if i < coercions.len() {
            coercions[i]
        } else {
            None
        };
        let coerced_expr =
            coerce_prepared_argument(graph, arg_expr, target_type, default_name, ansi, origin)?;
        out.push(CallArgument {
            name: arg_name,
            expression: coerced_expr,
        });
        i += 1;
    }
    Ok(out)
}

struct RefreshColumnNullabilityRewriter<'a> {
    schema: &'a RelationSchema,
}

impl ExpressionRewriter for RefreshColumnNullabilityRewriter<'_> {
    fn rewrite(
        &mut self,
        graph: &mut PlanGraph,
        _id: ExpressionId,
        expression: Expression,
        mapped: &[Option<ExpressionId>],
    ) -> PlanResult<ExpressionId> {
        if let ExpressionKind::Column(ColumnReference::Resolved(attr_id)) = expression.kind
            && let Some(attr) = self.schema.find_attribute(attr_id)
        {
            let target_nullable = attr.field.nullable;
            if let Deferred::Ready(mut field) = expression.field {
                field.nullable = target_nullable;
                return graph.add_expression(Expression {
                    kind: expression.kind,
                    field: Deferred::Ready(field),
                    properties: expression.properties,
                    origin: expression.origin,
                });
            }
        }
        rebuild_analyzed_expression(graph, expression, mapped)
    }
}

fn refresh_expr_list_nullability(
    graph: &mut PlanGraph,
    exprs: &[ExpressionId],
    schema: &RelationSchema,
) -> PlanResult<Vec<ExpressionId>> {
    let mut out = Vec::with_capacity(exprs.len());
    let mut i = 0usize;
    while i < exprs.len() {
        let mut rewriter = RefreshColumnNullabilityRewriter { schema };
        out.push(rewrite_expression(graph, exprs[i], false, &mut rewriter)?);
        i += 1;
    }
    Ok(out)
}

fn rebuild_empty_gs_wrappers(
    graph: &mut PlanGraph,
    mut wrappers: Vec<OuterFilterWrapper>,
    mut rebuilt: RelationId,
    mut current_schema: RelationSchema,
    domain_attr_ids: &[AttributeId],
    present_attr: &Attribute,
    boolean_type: DataTypeId,
    prepared: &PreparedSubqueryFunctions,
) -> PlanResult<RelationId> {
    let mut handled_empty_gs = false;
    while let Some(wrapper) = wrappers.pop() {
        let (next_rel, next_schema) = match wrapper {
            OuterFilterWrapper::Aggregate(agg, agg_schema, w_origin) => {
                rebuild_empty_gs_aggregate_wrapper(
                    graph,
                    agg,
                    agg_schema,
                    w_origin,
                    rebuilt,
                    &current_schema,
                    domain_attr_ids,
                    present_attr,
                    boolean_type,
                    prepared,
                    &mut handled_empty_gs,
                )?
            }
            other => {
                // Delegate any remaining non-empty-GS wrapper to single-step rebuild.
                let single = rebuild_outer_filter_wrappers(
                    graph,
                    vec![other],
                    rebuilt,
                    current_schema,
                    domain_attr_ids,
                )?;
                let next_schema = graph
                    .require_relation_schema(single, Origin::none())?
                    .clone();
                (single, next_schema)
            }
        };
        rebuilt = next_rel;
        current_schema = next_schema;
    }
    Ok(rebuilt)
}

#[expect(clippy::too_many_arguments)]
fn rebuild_empty_gs_aggregate_wrapper(
    graph: &mut PlanGraph,
    mut agg: Aggregate,
    mut agg_schema: RelationSchema,
    w_origin: Origin,
    rebuilt: RelationId,
    current_schema: &RelationSchema,
    domain_attr_ids: &[AttributeId],
    present_attr: &Attribute,
    boolean_type: DataTypeId,
    prepared: &PreparedSubqueryFunctions,
    handled_empty_gs: &mut bool,
) -> PlanResult<(RelationId, RelationSchema)> {
    agg.grouping = refresh_expr_list_nullability(graph, agg.grouping.as_slice(), current_schema)?;
    agg.aggregates =
        refresh_expr_list_nullability(graph, agg.aggregates.as_slice(), current_schema)?;
    let (has_empty, any_non_empty, gs_width) =
        grouping_set_has_empty_and_non_empty(graph, agg.grouping.as_slice());
    if *handled_empty_gs || !has_empty || gs_width > 62 {
        return rebuild_agg_wrapper_with_corr(
            graph,
            agg,
            agg_schema,
            rebuilt,
            current_schema,
            domain_attr_ids,
            w_origin,
        );
    }
    *handled_empty_gs = true;
    let present_col = graph.add_expression(Expression {
        kind: ExpressionKind::Column(ColumnReference::Resolved(present_attr.id)),
        field: Deferred::Ready(Field::new(
            present_attr.field.name,
            present_attr.field.data_type,
            true,
        )),
        properties: Deferred::Ready(ExpressionProperties::pure_total()),
        origin: w_origin,
    })?;
    agg.aggregates =
        rewrite_count_star_to_present_col(graph, agg.aggregates, present_col, w_origin)?;
    let filter_attrs = if any_non_empty && gs_width > 0 {
        let (cnt_expr, cnt_attr, gid_expr, gid_attr) =
            build_present_count_and_gid_exprs(graph, prepared, present_col, w_origin)?;
        agg.aggregates.push(cnt_expr);
        agg.aggregate_aliases.push(Some(cnt_attr.field.name));
        agg_schema.attributes.push(cnt_attr.clone());
        agg.aggregates.push(gid_expr);
        agg.aggregate_aliases.push(Some(gid_attr.field.name));
        agg_schema.attributes.push(gid_attr.clone());
        Some((cnt_attr, gid_attr))
    } else {
        None
    };
    let (agg_rel, out_schema) = rebuild_agg_wrapper_with_corr(
        graph,
        agg,
        agg_schema,
        rebuilt,
        current_schema,
        domain_attr_ids,
        w_origin,
    )?;
    if let Some((cnt_attr, gid_attr)) = filter_attrs {
        let filtered = filter_empty_gs_rows(
            graph,
            agg_rel,
            &out_schema,
            &cnt_attr,
            &gid_attr,
            gs_width,
            boolean_type,
            w_origin,
        )?;
        Ok((filtered, out_schema))
    } else {
        Ok((agg_rel, out_schema))
    }
}

fn filter_empty_gs_rows(
    graph: &mut PlanGraph,
    agg_rel: RelationId,
    out_schema: &RelationSchema,
    cnt_attr: &Attribute,
    gid_attr: &Attribute,
    gs_width: usize,
    boolean_type: DataTypeId,
    w_origin: Origin,
) -> PlanResult<RelationId> {
    let int64_type = graph.add_data_type(DataType::Int64)?;
    let zero_val = graph.add_value(Value::Int64(0))?;
    let zero_lit = graph.add_expression(Expression {
        kind: ExpressionKind::Literal(TypedValue {
            data_type: int64_type,
            value: Some(zero_val),
        }),
        field: Deferred::Ready(Field::new(cnt_attr.field.name, int64_type, false)),
        properties: Deferred::Ready(ExpressionProperties::constant_total()),
        origin: w_origin,
    })?;
    let cnt_ref = graph.add_expression(Expression {
        kind: ExpressionKind::Column(ColumnReference::Resolved(cnt_attr.id)),
        field: Deferred::Ready(cnt_attr.field.clone()),
        properties: Deferred::Ready(ExpressionProperties::pure_total()),
        origin: w_origin,
    })?;
    let gt_name = graph.intern_symbol("gt")?;
    let has_rows = graph.add_expression(Expression {
        kind: ExpressionKind::Binary {
            operator: BinaryOperator::GreaterThan,
            left: cnt_ref,
            right: zero_lit,
        },
        field: Deferred::Ready(Field::new(gt_name, boolean_type, false)),
        properties: Deferred::Ready(ExpressionProperties::pure_total()),
        origin: w_origin,
    })?;
    let full_mask = (1i64 << gs_width) - 1;
    let mask_val = graph.add_value(Value::Int64(full_mask))?;
    let mask_lit = graph.add_expression(Expression {
        kind: ExpressionKind::Literal(TypedValue {
            data_type: int64_type,
            value: Some(mask_val),
        }),
        field: Deferred::Ready(Field::new(gid_attr.field.name, int64_type, false)),
        properties: Deferred::Ready(ExpressionProperties::constant_total()),
        origin: w_origin,
    })?;
    let gid_ref = graph.add_expression(Expression {
        kind: ExpressionKind::Column(ColumnReference::Resolved(gid_attr.id)),
        field: Deferred::Ready(gid_attr.field.clone()),
        properties: Deferred::Ready(ExpressionProperties::pure_total()),
        origin: w_origin,
    })?;
    let eq_name = graph.intern_symbol("eq")?;
    let is_empty_set = graph.add_expression(Expression {
        kind: ExpressionKind::Binary {
            operator: BinaryOperator::Equal,
            left: gid_ref,
            right: mask_lit,
        },
        field: Deferred::Ready(Field::new(eq_name, boolean_type, false)),
        properties: Deferred::Ready(ExpressionProperties::pure_total()),
        origin: w_origin,
    })?;
    let or_name = graph.intern_symbol("or")?;
    let keep_pred = graph.add_expression(Expression {
        kind: ExpressionKind::Binary {
            operator: BinaryOperator::Or,
            left: has_rows,
            right: is_empty_set,
        },
        field: Deferred::Ready(Field::new(or_name, boolean_type, false)),
        properties: Deferred::Ready(ExpressionProperties::pure_total()),
        origin: w_origin,
    })?;
    graph.add_relation_detached(Relation {
        kind: RelationKind::Filter(Filter {
            input: agg_rel,
            predicate: keep_pred,
        }),
        schema: Deferred::Ready(out_schema.clone()),
        origin: w_origin,
    })
}

type DomainProjectionSpec = (
    Vec<SelectItem>,
    Vec<Attribute>,
    Vec<AttributeId>,
    Vec<(AttributeId, AttributeId)>,
);

fn build_domain_projection_items(
    graph: &mut PlanGraph,
    outer_attrs: &[Attribute],
    origin: Origin,
) -> PlanResult<DomainProjectionSpec> {
    let mut domain_items = Vec::with_capacity(outer_attrs.len());
    let mut domain_attrs = Vec::with_capacity(outer_attrs.len());
    let mut domain_attr_ids = Vec::with_capacity(outer_attrs.len());
    let mut mapping: Vec<(AttributeId, AttributeId)> = Vec::with_capacity(outer_attrs.len());
    let mut i = 0usize;
    while i < outer_attrs.len() {
        let oa = &outer_attrs[i];
        let col_expr = graph.add_expression(Expression {
            kind: ExpressionKind::Column(ColumnReference::Resolved(oa.id)),
            field: Deferred::Ready(oa.field.clone()),
            properties: Deferred::Ready(ExpressionProperties::pure_total()),
            origin,
        })?;
        let fresh_id = graph.allocate_attribute_id()?;
        domain_items.push(SelectItem::Expression {
            expression: col_expr,
            alias: Some(oa.field.name),
            metadata: None,
        });
        domain_attrs.push(Attribute {
            id: fresh_id,
            field: oa.field.clone(),
        });
        domain_attr_ids.push(fresh_id);
        mapping.push((oa.id, fresh_id));
        i += 1;
    }
    Ok((domain_items, domain_attrs, domain_attr_ids, mapping))
}

fn build_null_safe_domain_join_keys(
    graph: &mut PlanGraph,
    outer_attrs: &[Attribute],
    domain_attrs: &[Attribute],
    origin: Origin,
) -> PlanResult<Vec<JoinKeyPair>> {
    let mut final_equi = Vec::with_capacity(outer_attrs.len());
    let mut j = 0usize;
    while j < outer_attrs.len() {
        let oa = &outer_attrs[j];
        let da = &domain_attrs[j];
        let l_col = graph.add_expression(Expression {
            kind: ExpressionKind::Column(ColumnReference::Resolved(oa.id)),
            field: Deferred::Ready(oa.field.clone()),
            properties: Deferred::Ready(ExpressionProperties::pure_total()),
            origin,
        })?;
        let r_col = graph.add_expression(Expression {
            kind: ExpressionKind::Column(ColumnReference::Resolved(da.id)),
            field: Deferred::Ready(da.field.clone()),
            properties: Deferred::Ready(ExpressionProperties::pure_total()),
            origin,
        })?;
        final_equi.push(JoinKeyPair {
            left: l_col,
            right: r_col,
            null_safe: true,
        });
        j += 1;
    }
    Ok(final_equi)
}

struct SeededEmptyGsBase {
    seeded_base: RelationId,
    seeded_schema: RelationSchema,
    domain_attrs: Vec<Attribute>,
    domain_attr_ids: Vec<AttributeId>,
    present_attr: Attribute,
}

#[expect(clippy::too_many_arguments)]
fn build_seeded_empty_gs_base(
    graph: &mut PlanGraph,
    current_left: RelationId,
    outer_attrs: &[Attribute],
    base_rel: RelationId,
    filter_schema: &RelationSchema,
    outer_conj: &[ExpressionId],
    boolean_type: DataTypeId,
    and_name: SymbolId,
    origin: Origin,
) -> PlanResult<SeededEmptyGsBase> {
    let (domain_items, domain_attrs, domain_attr_ids, mapping) =
        build_domain_projection_items(graph, outer_attrs, origin)?;
    let domain_schema = RelationSchema::new(domain_attrs.clone());
    let domain_proj = graph.add_relation_detached(Relation {
        kind: RelationKind::Project(Project {
            input: current_left,
            items: domain_items,
        }),
        schema: Deferred::Ready(domain_schema.clone()),
        origin,
    })?;
    let domain_rel = graph.add_relation_detached(Relation {
        kind: RelationKind::Distinct(Distinct {
            input: domain_proj,
            on_exprs: None,
        }),
        schema: Deferred::Ready(domain_schema.clone()),
        origin,
    })?;

    let (marked_base, marked_schema, present_attr) =
        attach_domain_present_marker(graph, base_rel, filter_schema, boolean_type, origin)?;

    let outer_pred = combine_conjuncts(graph, outer_conj, boolean_type, and_name, origin)?;
    let remapped_pred = match outer_pred {
        Some(p) => {
            let mut rewriter = OuterRefRemapRewriter {
                mapping: mapping.as_slice(),
            };
            Some(rewrite_expression(graph, p, false, &mut rewriter)?)
        }
        None => None,
    };
    let (seed_equi, seed_residual) = split_join_equi_keys(
        graph,
        remapped_pred,
        &domain_schema,
        &marked_schema,
        boolean_type,
        and_name,
        origin,
    )?;
    let seeded_schema = build_join_schema(JoinKind::LeftOuter, &domain_schema, &marked_schema);
    let seeded_base = graph.add_relation_detached(Relation {
        kind: RelationKind::Join(Join {
            left: domain_rel,
            right: marked_base,
            kind: JoinKind::LeftOuter,
            condition: Deferred::Ready(JoinCondition {
                equi_keys: seed_equi,
                filter: seed_residual,
                null_aware: false,
            }),
            join_data_type: None,
            strategy: Deferred::pending(),
        }),
        schema: Deferred::Ready(seeded_schema.clone()),
        origin,
    })?;
    Ok(SeededEmptyGsBase {
        seeded_base,
        seeded_schema,
        domain_attrs,
        domain_attr_ids,
        present_attr,
    })
}

fn attach_domain_present_marker(
    graph: &mut PlanGraph,
    base_rel: RelationId,
    filter_schema: &RelationSchema,
    boolean_type: DataTypeId,
    origin: Origin,
) -> PlanResult<(RelationId, RelationSchema, Attribute)> {
    let present_name = graph.intern_symbol("__sail_domain_present")?;
    let true_val = graph.add_value(Value::Boolean(true))?;
    let true_expr = graph.add_expression(Expression {
        kind: ExpressionKind::Literal(TypedValue {
            data_type: boolean_type,
            value: Some(true_val),
        }),
        field: Deferred::Ready(Field::new(present_name, boolean_type, false)),
        properties: Deferred::Ready(ExpressionProperties::constant_total()),
        origin,
    })?;
    let present_attr = Attribute {
        id: graph.allocate_attribute_id()?,
        field: Field::new(present_name, boolean_type, false),
    };
    let mut base_items = Vec::with_capacity(filter_schema.attributes.len() + 1);
    let mut marked_attrs = Vec::with_capacity(filter_schema.attributes.len() + 1);
    append_passthrough_select_items(
        graph,
        filter_schema.attributes.as_slice(),
        origin,
        &mut base_items,
        &mut marked_attrs,
    )?;
    base_items.push(SelectItem::Expression {
        expression: true_expr,
        alias: Some(present_name),
        metadata: None,
    });
    marked_attrs.push(present_attr.clone());
    let marked_schema = RelationSchema::new(marked_attrs);
    let marked_base = graph.add_relation_detached(Relation {
        kind: RelationKind::Project(Project {
            input: base_rel,
            items: base_items,
        }),
        schema: Deferred::Ready(marked_schema.clone()),
        origin,
    })?;
    Ok((marked_base, marked_schema, present_attr))
}

#[expect(clippy::too_many_arguments)]
fn try_lower_empty_grouping_set_scalar_subquery(
    graph: &mut PlanGraph,
    current_left: RelationId,
    left_schema: &RelationSchema,
    subquery: RelationId,
    boolean_type: DataTypeId,
    and_name: SymbolId,
    orig_nullable: bool,
    prepared: &PreparedSubqueryFunctions,
    origin: Origin,
) -> PlanResult<Option<(RelationId, ExpressionId)>> {
    let orig_sub_schema = graph.require_relation_schema(subquery, origin)?.clone();
    let Some(first_attr) = orig_sub_schema.attributes.first().cloned() else {
        return Ok(None);
    };
    let (wrappers, found_site) = unwrap_subquery_to_filter(graph, subquery, origin)?;
    let Some(FoundCorrSite::Filter(filter, filter_schema, filter_origin)) = found_site else {
        return Ok(None);
    };
    if !wrappers_have_empty_grouping_set(graph, wrappers.as_slice()) {
        return Ok(None);
    }
    if relation_contains_outer_ref(graph, filter.input) {
        return Ok(None);
    }
    let conjuncts = split_conjuncts(graph, filter.predicate)?;
    let mut inner_conj = Vec::new();
    let mut outer_conj = Vec::new();
    split_inner_outer_conjuncts(
        graph,
        conjuncts.as_slice(),
        &mut inner_conj,
        &mut outer_conj,
    );
    if outer_conj.is_empty() {
        return Ok(None);
    }
    if !wrappers_have_generate(wrappers.as_slice())
        && !outer_conj_has_direct_or_injective_eq(graph, outer_conj.as_slice())
    {
        return Ok(None);
    }
    let outer_attrs = collect_outer_ref_attributes(graph, outer_conj.as_slice(), left_schema);
    if outer_attrs.is_empty() {
        return Ok(None);
    }
    let inner_pred =
        combine_conjuncts(graph, inner_conj.as_slice(), boolean_type, and_name, origin)?;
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

    let seeded = build_seeded_empty_gs_base(
        graph,
        current_left,
        outer_attrs.as_slice(),
        base_rel,
        &filter_schema,
        outer_conj.as_slice(),
        boolean_type,
        and_name,
        origin,
    )?;

    let rebuilt = rebuild_empty_gs_wrappers(
        graph,
        wrappers,
        seeded.seeded_base,
        seeded.seeded_schema,
        seeded.domain_attr_ids.as_slice(),
        &seeded.present_attr,
        boolean_type,
        prepared,
    )?;
    finish_empty_gs_scalar_join(
        graph,
        current_left,
        left_schema,
        rebuilt,
        outer_attrs.as_slice(),
        seeded.domain_attrs.as_slice(),
        first_attr,
        orig_nullable,
        origin,
    )
}

#[expect(clippy::too_many_arguments)]
fn finish_empty_gs_scalar_join(
    graph: &mut PlanGraph,
    current_left: RelationId,
    left_schema: &RelationSchema,
    rebuilt: RelationId,
    outer_attrs: &[Attribute],
    domain_attrs: &[Attribute],
    first_attr: Attribute,
    orig_nullable: bool,
    origin: Origin,
) -> PlanResult<Option<(RelationId, ExpressionId)>> {
    let rebuilt_schema = graph.require_relation_schema(rebuilt, origin)?.clone();
    let final_equi = build_null_safe_domain_join_keys(graph, outer_attrs, domain_attrs, origin)?;
    let out_schema = build_join_schema(JoinKind::LeftOuter, left_schema, &rebuilt_schema);
    let joined = graph.add_relation_detached(Relation {
        kind: RelationKind::Join(Join {
            left: current_left,
            right: rebuilt,
            kind: JoinKind::LeftOuter,
            condition: Deferred::Ready(JoinCondition {
                equi_keys: final_equi,
                filter: None,
                null_aware: false,
            }),
            join_data_type: None,
            strategy: Deferred::pending(),
        }),
        schema: Deferred::Ready(out_schema),
        origin,
    })?;
    let mut col_field = first_attr.field;
    col_field.nullable = orig_nullable;
    let col_expr = graph.add_expression(Expression {
        kind: ExpressionKind::Column(ColumnReference::Resolved(first_attr.id)),
        field: Deferred::Ready(col_field),
        properties: Deferred::Ready(ExpressionProperties::pure_total()),
        origin,
    })?;
    Ok(Some((joined, col_expr)))
}

fn wrap_false_filter(
    graph: &mut PlanGraph,
    input: RelationId,
    schema: &RelationSchema,
    boolean_type: DataTypeId,
    origin: Origin,
) -> PlanResult<RelationId> {
    let false_sym = graph.intern_symbol("__sail_false")?;
    let false_val = graph.add_value(Value::Boolean(false))?;
    let false_lit = graph.add_expression(Expression {
        kind: ExpressionKind::Literal(TypedValue {
            data_type: boolean_type,
            value: Some(false_val),
        }),
        field: Deferred::Ready(Field::new(false_sym, boolean_type, false)),
        properties: Deferred::Ready(ExpressionProperties::pure_total()),
        origin,
    })?;
    graph.add_relation_detached(Relation {
        kind: RelationKind::Filter(Filter {
            input,
            predicate: false_lit,
        }),
        schema: Deferred::Ready(schema.clone()),
        origin,
    })
}

fn project_to_attributes(
    graph: &mut PlanGraph,
    input: RelationId,
    attrs: &[Attribute],
    origin: Origin,
) -> PlanResult<RelationId> {
    let mut items = Vec::with_capacity(attrs.len());
    let mut out_attrs = Vec::with_capacity(attrs.len());
    append_passthrough_select_items(graph, attrs, origin, &mut items, &mut out_attrs)?;
    graph.add_relation_detached(Relation {
        kind: RelationKind::Project(Project { input, items }),
        schema: Deferred::Ready(RelationSchema::new(out_attrs)),
        origin,
    })
}

fn join_condition_contains_subquery(
    graph: &PlanGraph,
    condition: &Deferred<JoinCondition, sail_plan_core::graph::JoinCriteriaSyntax>,
) -> bool {
    let Deferred::Ready(cond) = condition else {
        return false;
    };
    if let Some(filter) = cond.filter
        && expressions_contain_subquery(graph, &[filter])
    {
        return true;
    }
    let mut i = 0usize;
    while i < cond.equi_keys.len() {
        if expressions_contain_subquery(graph, &[cond.equi_keys[i].left, cond.equi_keys[i].right]) {
            return true;
        }
        i += 1;
    }
    false
}

fn window_items_contain_subquery(graph: &PlanGraph, items: &[WindowItem]) -> bool {
    let mut i = 0usize;
    while i < items.len() {
        if expressions_contain_subquery(graph, &[items[i].expression]) {
            return true;
        }
        i += 1;
    }
    false
}

fn split_subquery_join_equi_keys(
    graph: &mut PlanGraph,
    equi_keys: Vec<JoinKeyPair>,
    boolean_type: DataTypeId,
    origin: Origin,
) -> PlanResult<(Vec<JoinKeyPair>, Vec<ExpressionId>)> {
    let mut kept_equi = Vec::with_capacity(equi_keys.len());
    let mut extra_filters = Vec::new();
    for pair in equi_keys {
        if expressions_contain_subquery(graph, &[pair.left, pair.right]) {
            let eq_sym = graph.intern_symbol("__sail_join_eq")?;
            let eq_expr = graph.add_expression(Expression {
                kind: ExpressionKind::Binary {
                    operator: BinaryOperator::Equal,
                    left: pair.left,
                    right: pair.right,
                },
                field: Deferred::Ready(Field::new(eq_sym, boolean_type, true)),
                properties: Deferred::Ready(ExpressionProperties::pure_total()),
                origin,
            })?;
            extra_filters.push(eq_expr);
        } else {
            kept_equi.push(pair);
        }
    }
    Ok((kept_equi, extra_filters))
}

fn append_tail_attributes(out: &mut Vec<Attribute>, src: &[Attribute], start: usize) {
    let mut i = start;
    while i < src.len() {
        out.push(src[i].clone());
        i += 1;
    }
}

fn resolve_join_out_schema(
    orig_schema_deferred: Deferred<RelationSchema, ()>,
    kind: JoinKind,
    left_schema: &RelationSchema,
    right_schema: &RelationSchema,
) -> RelationSchema {
    match orig_schema_deferred {
        Deferred::Ready(s) => s,
        Deferred::Pending(_) => build_join_schema(kind, left_schema, right_schema),
    }
}

impl RewriteSubqueriesRelationRewriter {
    fn lower_window_items_subqueries(
        &self,
        graph: &mut PlanGraph,
        mut current: RelationId,
        items: Vec<WindowItem>,
        mapped: &[Option<RelationId>],
        origin: Origin,
    ) -> PlanResult<(RelationId, Vec<WindowItem>)> {
        let mut new_items = Vec::with_capacity(items.len());
        for item in items {
            let (next_in, rewritten_expr) = self.lower_scalar_subqueries_in_expr(
                graph,
                current,
                item.expression,
                mapped,
                origin,
            )?;
            current = next_in;
            new_items.push(WindowItem {
                expression: rewritten_expr,
                alias: item.alias,
            });
        }
        Ok((current, new_items))
    }

    fn lower_window_with_subqueries(
        &self,
        graph: &mut PlanGraph,
        mut win: WindowRelation,
        orig_schema_deferred: Deferred<RelationSchema, ()>,
        mapped: &[Option<RelationId>],
        origin: Origin,
    ) -> PlanResult<RelationId> {
        let orig_input = require_mapped_relation(mapped, win.input, origin)?;
        if !window_items_contain_subquery(graph, win.items.as_slice()) {
            win.input = orig_input;
            return graph.add_relation_detached(Relation {
                kind: RelationKind::Window(win),
                schema: orig_schema_deferred,
                origin,
            });
        }
        let orig_in_schema = graph.require_relation_schema(orig_input, origin)?.clone();
        let orig_out_schema = match orig_schema_deferred {
            Deferred::Ready(s) => s,
            Deferred::Pending(_) => return Err(PlanError::ConstraintViolation { origin }),
        };
        let (current, new_items) =
            self.lower_window_items_subqueries(graph, orig_input, win.items, mapped, origin)?;
        let cur_in_schema = graph.require_relation_schema(current, origin)?.clone();
        let added_cols = cur_in_schema.attributes.len() != orig_in_schema.attributes.len();
        let mut win_out_attrs = cur_in_schema.attributes.clone();
        append_tail_attributes(
            &mut win_out_attrs,
            orig_out_schema.attributes.as_slice(),
            orig_in_schema.attributes.len(),
        );
        let win_rel = graph.add_relation_detached(Relation {
            kind: RelationKind::Window(WindowRelation {
                input: current,
                items: new_items,
            }),
            schema: Deferred::Ready(RelationSchema::new(win_out_attrs)),
            origin,
        })?;
        if added_cols {
            project_to_attributes(
                graph,
                win_rel,
                orig_out_schema.attributes.as_slice(),
                origin,
            )
        } else {
            Ok(win_rel)
        }
    }

    fn lower_join_with_subqueries(
        &self,
        graph: &mut PlanGraph,
        join: Join,
        orig_schema_deferred: Deferred<RelationSchema, ()>,
        mapped: &[Option<RelationId>],
        origin: Origin,
    ) -> PlanResult<RelationId> {
        let mut left = require_mapped_relation(mapped, join.left, origin)?;
        let mut right = require_mapped_relation(mapped, join.right, origin)?;
        let left_schema = graph.require_relation_schema(left, origin)?.clone();
        let right_schema = graph.require_relation_schema(right, origin)?.clone();
        let orig_out_schema =
            resolve_join_out_schema(orig_schema_deferred, join.kind, &left_schema, &right_schema);
        let Deferred::Ready(cond) = join.condition else {
            return Err(PlanError::ConstraintViolation { origin });
        };

        let (kept_equi, mut extra_filters) =
            split_subquery_join_equi_keys(graph, cond.equi_keys, self.boolean_type, origin)?;
        if let Some(f) = cond.filter {
            extra_filters.push(f);
        }
        let combined_filter = combine_conjuncts(
            graph,
            extra_filters.as_slice(),
            self.boolean_type,
            self.and_name,
            origin,
        )?;

        if join.kind == JoinKind::Inner {
            let base_join = graph.add_relation_detached(Relation {
                kind: RelationKind::Join(Join {
                    left,
                    right,
                    kind: JoinKind::Inner,
                    condition: Deferred::Ready(JoinCondition {
                        equi_keys: kept_equi,
                        filter: None,
                        null_aware: cond.null_aware,
                    }),
                    join_data_type: join.join_data_type,
                    strategy: join.strategy,
                }),
                schema: Deferred::Ready(orig_out_schema.clone()),
                origin,
            })?;
            let Some(pred) = combined_filter else {
                return Ok(base_join);
            };
            let conjuncts = split_conjuncts(graph, pred)?;
            let mut residuals = Vec::new();
            let current = self.lower_filter_conjuncts(
                graph,
                base_join,
                conjuncts.as_slice(),
                mapped,
                &mut residuals,
                origin,
            )?;
            let filtered = match combine_conjuncts(
                graph,
                residuals.as_slice(),
                self.boolean_type,
                self.and_name,
                origin,
            )? {
                Some(residual_pred) => {
                    let cur_schema = graph.require_relation_schema(current, origin)?.clone();
                    graph.add_relation_detached(Relation {
                        kind: RelationKind::Filter(Filter {
                            input: current,
                            predicate: residual_pred,
                        }),
                        schema: Deferred::Ready(cur_schema),
                        origin,
                    })?
                }
                None => current,
            };
            let final_schema = graph.require_relation_schema(filtered, origin)?.clone();
            if final_schema.attributes.len() != orig_out_schema.attributes.len() {
                return project_to_attributes(
                    graph,
                    filtered,
                    orig_out_schema.attributes.as_slice(),
                    origin,
                );
            }
            return Ok(filtered);
        }

        // Non-inner join: lower uncorrelated / left-side subqueries on `left` and
        // right-side subqueries on `right`, then project back to `orig_out_schema`.
        let final_filter = match combined_filter {
            Some(f) if expressions_contain_subquery(graph, &[f]) => {
                let (next_left, f1) =
                    self.lower_scalar_subqueries_in_expr(graph, left, f, mapped, origin)?;
                left = next_left;
                if expressions_contain_subquery(graph, &[f1]) {
                    let (next_right, f2) =
                        self.lower_scalar_subqueries_in_expr(graph, right, f1, mapped, origin)?;
                    right = next_right;
                    Some(f2)
                } else {
                    Some(f1)
                }
            }
            other => other,
        };
        let new_left_schema = graph.require_relation_schema(left, origin)?.clone();
        let new_right_schema = graph.require_relation_schema(right, origin)?.clone();
        let new_join_schema = build_join_schema(join.kind, &new_left_schema, &new_right_schema);
        let needs_proj = new_join_schema.attributes.len() != orig_out_schema.attributes.len();
        let joined = graph.add_relation_detached(Relation {
            kind: RelationKind::Join(Join {
                left,
                right,
                kind: join.kind,
                condition: Deferred::Ready(JoinCondition {
                    equi_keys: kept_equi,
                    filter: final_filter,
                    null_aware: cond.null_aware,
                }),
                join_data_type: join.join_data_type,
                strategy: join.strategy,
            }),
            schema: Deferred::Ready(new_join_schema),
            origin,
        })?;
        if needs_proj {
            project_to_attributes(graph, joined, orig_out_schema.attributes.as_slice(), origin)
        } else {
            Ok(joined)
        }
    }
}

fn effective_subquery_after_top_sort(subquery: RelationId, top: &TopLimitSortInfo) -> RelationId {
    if top.has_limit_or_sort && top.fetch.is_none() && top.offset == 0 {
        top.inner
    } else {
        subquery
    }
}

#[expect(clippy::too_many_arguments)]
fn try_handle_in_subquery_top_limit(
    graph: &mut PlanGraph,
    left: RelationId,
    left_schema: &RelationSchema,
    lhs_expr: ExpressionId,
    orig_sub_schema: &RelationSchema,
    top: &TopLimitSortInfo,
    negated: bool,
    boolean_type: DataTypeId,
    and_name: SymbolId,
    prepared: &PreparedSubqueryFunctions,
    origin: Origin,
) -> PlanResult<Option<RelationId>> {
    if !top.has_limit_or_sort {
        return Ok(None);
    }
    match top.fetch {
        Some(0) => {
            if negated {
                return Ok(Some(left));
            }
            let empty_rel = wrap_false_filter(graph, left, left_schema, boolean_type, origin)?;
            return Ok(Some(empty_rel));
        }
        None if top.offset == 0 => return Ok(None),
        _ => {}
    }
    let Some((windowed_sub, mut equi_keys)) = try_lower_correlated_limit_subquery(
        graph,
        top.inner,
        left_schema,
        top.sort_order.as_slice(),
        top.offset,
        top.fetch,
        boolean_type,
        and_name,
        prepared,
        origin,
    )?
    else {
        return Ok(None);
    };
    let in_keys = build_in_subquery_key_pairs(graph, lhs_expr, orig_sub_schema, origin)?;
    for pair in in_keys {
        equi_keys.push(pair);
    }
    let kind = if negated {
        JoinKind::LeftAnti
    } else {
        JoinKind::LeftSemi
    };
    let joined = graph.add_relation_detached(Relation {
        kind: RelationKind::Join(Join {
            left,
            right: windowed_sub,
            kind,
            condition: Deferred::Ready(JoinCondition {
                equi_keys,
                filter: None,
                null_aware: negated,
            }),
            join_data_type: None,
            strategy: Deferred::pending(),
        }),
        schema: Deferred::Ready(left_schema.clone()),
        origin,
    })?;
    Ok(Some(joined))
}

#[expect(clippy::too_many_arguments)]
fn try_handle_lateral_join_top_limit(
    graph: &mut PlanGraph,
    left: RelationId,
    left_schema: &RelationSchema,
    right: RelationId,
    join_kind: JoinKind,
    lateral_condition: Option<ExpressionId>,
    boolean_type: DataTypeId,
    and_name: SymbolId,
    prepared: &PreparedSubqueryFunctions,
    origin: Origin,
) -> PlanResult<Option<RelationId>> {
    let top = extract_top_limit_and_sort(graph, right);
    if !top.has_limit_or_sort {
        return Ok(None);
    }
    let orig_right_schema = graph.require_relation_schema(right, origin)?.clone();
    match top.fetch {
        Some(0) => {
            let false_val = graph.add_value(Value::Boolean(false))?;
            let false_sym = graph.intern_symbol("false")?;
            let false_expr = graph.add_expression(Expression {
                kind: ExpressionKind::Literal(TypedValue {
                    data_type: boolean_type,
                    value: Some(false_val),
                }),
                field: Deferred::Ready(Field::new(false_sym, boolean_type, false)),
                properties: Deferred::Ready(ExpressionProperties::pure_total()),
                origin,
            })?;
            let empty_right = graph.add_relation_detached(Relation {
                kind: RelationKind::Filter(Filter {
                    input: right,
                    predicate: false_expr,
                }),
                schema: Deferred::Ready(orig_right_schema.clone()),
                origin,
            })?;
            let out_schema = build_join_schema(join_kind, left_schema, &orig_right_schema);
            let joined = graph.add_relation_detached(Relation {
                kind: RelationKind::Join(Join {
                    left,
                    right: empty_right,
                    kind: join_kind,
                    condition: Deferred::Ready(JoinCondition {
                        equi_keys: Vec::new(),
                        filter: lateral_condition,
                        null_aware: false,
                    }),
                    join_data_type: None,
                    strategy: Deferred::pending(),
                }),
                schema: Deferred::Ready(out_schema),
                origin,
            })?;
            return Ok(Some(joined));
        }
        None if top.offset == 0 => return Ok(None),
        _ => {}
    }
    let Some((windowed_sub, equi_keys)) = try_lower_correlated_limit_subquery(
        graph,
        top.inner,
        left_schema,
        top.sort_order.as_slice(),
        top.offset,
        top.fetch,
        boolean_type,
        and_name,
        prepared,
        origin,
    )?
    else {
        return Ok(None);
    };
    let win_schema = graph.require_relation_schema(windowed_sub, origin)?.clone();
    let joined_schema = build_join_schema(join_kind, left_schema, &win_schema);
    let joined = graph.add_relation_detached(Relation {
        kind: RelationKind::Join(Join {
            left,
            right: windowed_sub,
            kind: join_kind,
            condition: Deferred::Ready(JoinCondition {
                equi_keys,
                filter: lateral_condition,
                null_aware: false,
            }),
            join_data_type: None,
            strategy: Deferred::pending(),
        }),
        schema: Deferred::Ready(joined_schema),
        origin,
    })?;
    let expected_out = build_join_schema(join_kind, left_schema, &orig_right_schema);
    let proj_items =
        build_attribute_passthrough_items(graph, expected_out.attributes.as_slice(), origin)?;
    let projected = graph.add_relation_detached(Relation {
        kind: RelationKind::Project(Project {
            input: joined,
            items: proj_items,
        }),
        schema: Deferred::Ready(expected_out),
        origin,
    })?;
    Ok(Some(projected))
}

fn build_attribute_passthrough_items(
    graph: &mut PlanGraph,
    attrs: &[Attribute],
    origin: Origin,
) -> PlanResult<Vec<SelectItem>> {
    let mut items = Vec::with_capacity(attrs.len());
    let mut i = 0usize;
    while i < attrs.len() {
        let attr = &attrs[i];
        let col_expr = graph.add_expression(Expression {
            kind: ExpressionKind::Column(ColumnReference::Resolved(attr.id)),
            field: Deferred::Ready(attr.field.clone()),
            properties: Deferred::Ready(ExpressionProperties::pure_total()),
            origin,
        })?;
        items.push(SelectItem::Expression {
            expression: col_expr,
            alias: Some(attr.field.name),
            metadata: None,
        });
        i += 1;
    }
    Ok(items)
}

#[expect(clippy::too_many_arguments)]
fn try_handle_scalar_subquery_top_limit(
    graph: &mut PlanGraph,
    current: RelationId,
    left_schema: &RelationSchema,
    first_attr: &Attribute,
    top: &TopLimitSortInfo,
    orig_nullable: bool,
    boolean_type: DataTypeId,
    and_name: SymbolId,
    prepared: &PreparedSubqueryFunctions,
    origin: Origin,
) -> PlanResult<Option<(RelationId, ExpressionId)>> {
    if !top.has_limit_or_sort {
        return Ok(None);
    }
    match top.fetch {
        Some(0) => {
            let mut null_field = first_attr.field.clone();
            null_field.nullable = orig_nullable;
            let lit_expr = graph.add_expression(Expression {
                kind: ExpressionKind::Literal(TypedValue {
                    data_type: first_attr.field.data_type,
                    value: None,
                }),
                field: Deferred::Ready(null_field),
                properties: Deferred::Ready(ExpressionProperties::pure_total()),
                origin,
            })?;
            return Ok(Some((current, lit_expr)));
        }
        None if top.offset == 0 => return Ok(None),
        _ => {}
    }
    let Some((windowed_sub, equi_keys)) = try_lower_correlated_limit_subquery(
        graph,
        top.inner,
        left_schema,
        top.sort_order.as_slice(),
        top.offset,
        top.fetch,
        boolean_type,
        and_name,
        prepared,
        origin,
    )?
    else {
        return Ok(None);
    };
    let win_schema = graph.require_relation_schema(windowed_sub, origin)?.clone();
    let out_schema = build_join_schema(JoinKind::LeftOuter, left_schema, &win_schema);
    let joined = graph.add_relation_detached(Relation {
        kind: RelationKind::Join(Join {
            left: current,
            right: windowed_sub,
            kind: JoinKind::LeftOuter,
            condition: Deferred::Ready(JoinCondition {
                equi_keys,
                filter: None,
                null_aware: false,
            }),
            join_data_type: None,
            strategy: Deferred::pending(),
        }),
        schema: Deferred::Ready(out_schema),
        origin,
    })?;
    let mut col_field = first_attr.field.clone();
    col_field.nullable = orig_nullable;
    let col_expr = graph.add_expression(Expression {
        kind: ExpressionKind::Column(ColumnReference::Resolved(first_attr.id)),
        field: Deferred::Ready(col_field),
        properties: Deferred::Ready(ExpressionProperties::pure_total()),
        origin,
    })?;
    Ok(Some((joined, col_expr)))
}

struct TopLimitSortInfo {
    inner: RelationId,
    sort_order: Vec<SortOrderExpr>,
    offset: u64,
    fetch: Option<u64>,
    has_limit_or_sort: bool,
}

fn extract_top_limit_and_sort(graph: &PlanGraph, subquery: RelationId) -> TopLimitSortInfo {
    let mut cur = subquery;
    let mut sort_order = Vec::new();
    let mut offset = 0u64;
    let mut fetch: Option<u64> = None;
    let mut has_limit_or_sort = false;
    let mut visited = vec![false; graph.relations().len()];
    let mut keep_going = true;
    while keep_going {
        let idx = cur.0 as usize;
        if idx >= visited.len() || visited[idx] {
            keep_going = false;
        } else {
            visited[idx] = true;
            match graph.relation(cur) {
                Some(rel) => match &rel.kind {
                    RelationKind::Limit(limit) => {
                        has_limit_or_sort = true;
                        if let Some(f) = limit.resolved_fetch {
                            fetch = match fetch {
                                Some(prev) => Some(if f < prev { f } else { prev }),
                                None => Some(f),
                            };
                        }
                        if let Some(s) = limit.resolved_skip {
                            offset = offset.saturating_add(s);
                        }
                        cur = limit.input;
                    }
                    RelationKind::Sort(sort) => {
                        has_limit_or_sort = true;
                        if sort_order.is_empty() {
                            sort_order = sort.order.clone();
                        }
                        if let Some(f) = sort.fetch {
                            fetch = match fetch {
                                Some(prev) => Some(if f < prev { f } else { prev }),
                                None => Some(f),
                            };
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
    }
    TopLimitSortInfo {
        inner: cur,
        sort_order,
        offset,
        fetch,
        has_limit_or_sort,
    }
}

#[expect(clippy::too_many_arguments)]
fn try_lower_correlated_limit_subquery(
    graph: &mut PlanGraph,
    inner: RelationId,
    left_schema: &RelationSchema,
    sort_order: &[SortOrderExpr],
    offset: u64,
    fetch: Option<u64>,
    boolean_type: DataTypeId,
    and_name: SymbolId,
    prepared: &PreparedSubqueryFunctions,
    origin: Origin,
) -> PlanResult<Option<(RelationId, Vec<JoinKeyPair>)>> {
    let (clean_inner, corr_filter) =
        strip_outer_filter(graph, inner, boolean_type, and_name, origin)?;
    let Some(corr_pred) = corr_filter else {
        return Ok(None);
    };
    let clean_schema = graph.require_relation_schema(clean_inner, origin)?.clone();
    let (equi_keys, residual_filter) = split_join_equi_keys(
        graph,
        Some(corr_pred),
        left_schema,
        &clean_schema,
        boolean_type,
        and_name,
        origin,
    )?;
    if equi_keys.is_empty() || residual_filter.is_some() {
        return Ok(None);
    }
    let mut partition_by = Vec::with_capacity(equi_keys.len());
    for pair in &equi_keys {
        partition_by.push(pair.right);
    }
    let (win_rel, rn_attr) = build_row_number_window_relation(
        graph,
        clean_inner,
        &clean_schema,
        partition_by,
        sort_order,
        prepared,
        origin,
    )?;
    let filtered = build_rn_range_filter(
        graph,
        win_rel,
        &rn_attr,
        offset,
        fetch,
        boolean_type,
        and_name,
        origin,
    )?;
    Ok(Some((filtered, equi_keys)))
}

fn build_row_number_window_relation(
    graph: &mut PlanGraph,
    input: RelationId,
    input_schema: &RelationSchema,
    partition_by: Vec<ExpressionId>,
    sort_order: &[SortOrderExpr],
    prepared: &PreparedSubqueryFunctions,
    origin: Origin,
) -> PlanResult<(RelationId, Attribute)> {
    let rn_col_name = graph.intern_symbol("__sail_corr_rn")?;
    let (call_expr, rn_type, rn_nullable) = add_prepared_system_call(
        graph,
        prepared,
        SubqueryPreparedCallKind::RowNumber,
        Vec::new(),
        rn_col_name,
        &DataType::Int32,
        false,
        origin,
    )?;
    let win_expr = graph.add_expression(Expression {
        kind: ExpressionKind::Window(WindowExpression {
            function: call_expr,
            spec: WindowSpec::Inline {
                cluster_by: Vec::new(),
                partition_by,
                order_by: sort_order.to_vec(),
                frame: None,
            },
        }),
        field: Deferred::Ready(Field::new(rn_col_name, rn_type, rn_nullable)),
        properties: Deferred::Ready(ExpressionProperties::pure_total()),
        origin,
    })?;
    let rn_attr_id = graph.allocate_attribute_id()?;
    let rn_attr = Attribute {
        id: rn_attr_id,
        field: Field::new(rn_col_name, rn_type, rn_nullable),
    };
    let mut out_attrs = input_schema.attributes.clone();
    out_attrs.push(rn_attr.clone());
    let win_rel = graph.add_relation_detached(Relation {
        kind: RelationKind::Window(WindowRelation {
            input,
            items: vec![WindowItem {
                expression: win_expr,
                alias: rn_col_name,
            }],
        }),
        schema: Deferred::Ready(RelationSchema::new(out_attrs)),
        origin,
    })?;
    Ok((win_rel, rn_attr))
}

fn build_rn_range_filter(
    graph: &mut PlanGraph,
    input: RelationId,
    rn_attr: &Attribute,
    offset: u64,
    fetch: Option<u64>,
    boolean_type: DataTypeId,
    and_name: SymbolId,
    origin: Origin,
) -> PlanResult<RelationId> {
    let int32_type = rn_attr.field.data_type;
    let rn_col = graph.add_expression(Expression {
        kind: ExpressionKind::Column(ColumnReference::Resolved(rn_attr.id)),
        field: Deferred::Ready(rn_attr.field.clone()),
        properties: Deferred::Ready(ExpressionProperties::pure_total()),
        origin,
    })?;
    let mut preds = Vec::new();
    if offset > 0 {
        let off_i32 = if offset > i32::MAX as u64 {
            i32::MAX
        } else {
            offset as i32
        };
        let off_sym = graph.intern_symbol("__sail_rn_off")?;
        let off_val = graph.add_value(Value::Int32(off_i32))?;
        let off_lit = graph.add_expression(Expression {
            kind: ExpressionKind::Literal(TypedValue {
                data_type: int32_type,
                value: Some(off_val),
            }),
            field: Deferred::Ready(Field::new(off_sym, int32_type, false)),
            properties: Deferred::Ready(ExpressionProperties::pure_total()),
            origin,
        })?;
        let gt_sym = graph.intern_symbol("__sail_rn_gt")?;
        let gt_expr = graph.add_expression(Expression {
            kind: ExpressionKind::Binary {
                operator: BinaryOperator::GreaterThan,
                left: rn_col,
                right: off_lit,
            },
            field: Deferred::Ready(Field::new(gt_sym, boolean_type, false)),
            properties: Deferred::Ready(ExpressionProperties::pure_total()),
            origin,
        })?;
        preds.push(gt_expr);
    }
    if let Some(lim) = fetch {
        let end_u64 = offset.saturating_add(lim);
        let end_i32 = if end_u64 > i32::MAX as u64 {
            i32::MAX
        } else {
            end_u64 as i32
        };
        let end_sym = graph.intern_symbol("__sail_rn_end")?;
        let end_val = graph.add_value(Value::Int32(end_i32))?;
        let end_lit = graph.add_expression(Expression {
            kind: ExpressionKind::Literal(TypedValue {
                data_type: int32_type,
                value: Some(end_val),
            }),
            field: Deferred::Ready(Field::new(end_sym, int32_type, false)),
            properties: Deferred::Ready(ExpressionProperties::pure_total()),
            origin,
        })?;
        let lte_sym = graph.intern_symbol("__sail_rn_lte")?;
        let lte_expr = graph.add_expression(Expression {
            kind: ExpressionKind::Binary {
                operator: BinaryOperator::LessThanOrEqual,
                left: rn_col,
                right: end_lit,
            },
            field: Deferred::Ready(Field::new(lte_sym, boolean_type, false)),
            properties: Deferred::Ready(ExpressionProperties::pure_total()),
            origin,
        })?;
        preds.push(lte_expr);
    }
    let Some(predicate) =
        combine_conjuncts(graph, preds.as_slice(), boolean_type, and_name, origin)?
    else {
        return Ok(input);
    };
    let in_schema = graph.require_relation_schema(input, origin)?.clone();
    graph.add_relation_detached(Relation {
        kind: RelationKind::Filter(Filter { input, predicate }),
        schema: Deferred::Ready(in_schema),
        origin,
    })
}

struct InequalityScalarAggSpec {
    top_proj_expr: Option<ExpressionId>,
    top_proj_attr: Option<Attribute>,
    having_pred: Option<ExpressionId>,
    agg: Aggregate,
    agg_schema: RelationSchema,
    agg_origin: Origin,
}

fn skip_subquery_alias_and_sort(graph: &PlanGraph, start: RelationId) -> RelationId {
    let mut cur = start;
    let mut visited = vec![false; graph.relations().len()];
    let mut keep_going = true;
    while keep_going {
        let idx = cur.0 as usize;
        if idx >= visited.len() || visited[idx] {
            keep_going = false;
        } else {
            visited[idx] = true;
            match graph.relation(cur) {
                Some(rel) => match &rel.kind {
                    RelationKind::SubqueryAlias(alias) => {
                        cur = alias.input;
                    }
                    RelationKind::Sort(sort) => {
                        cur = sort.input;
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
    }
    cur
}

fn extract_single_project_expr(items: &[SelectItem]) -> Option<ExpressionId> {
    if items.len() != 1 {
        return None;
    }
    match &items[0] {
        SelectItem::Expression { expression, .. } => Some(*expression),
        _ => None,
    }
}

fn unwrap_inequality_scalar_agg(
    graph: &PlanGraph,
    subquery: RelationId,
) -> Option<InequalityScalarAggSpec> {
    let mut cur = skip_subquery_alias_and_sort(graph, subquery);
    let mut top_proj_expr: Option<ExpressionId> = None;
    let mut top_proj_attr: Option<Attribute> = None;
    if let Some(rel) = graph.relation(cur)
        && let RelationKind::Project(proj) = &rel.kind
        && let Deferred::Ready(proj_schema) = &rel.schema
        && proj_schema.attributes.len() == 1
        && let Some(expr_id) = extract_single_project_expr(proj.items.as_slice())
    {
        top_proj_expr = Some(expr_id);
        top_proj_attr = Some(proj_schema.attributes[0].clone());
        cur = skip_subquery_alias_and_sort(graph, proj.input);
    }
    let mut having_pred: Option<ExpressionId> = None;
    if let Some(rel) = graph.relation(cur)
        && let RelationKind::Filter(filter) = &rel.kind
    {
        having_pred = Some(filter.predicate);
        cur = skip_subquery_alias_and_sort(graph, filter.input);
    }
    let agg_rel = graph.relation(cur)?;
    let RelationKind::Aggregate(agg) = &agg_rel.kind else {
        return None;
    };
    let Deferred::Ready(agg_schema) = &agg_rel.schema else {
        return None;
    };
    if !agg.grouping.is_empty()
        || agg.aggregates.is_empty()
        || agg_schema.attributes.len() != agg.aggregates.len()
    {
        return None;
    }
    Some(InequalityScalarAggSpec {
        top_proj_expr,
        top_proj_attr,
        having_pred,
        agg: agg.clone(),
        agg_schema: agg_schema.clone(),
        agg_origin: agg_rel.origin,
    })
}

fn schema_contains_map(graph: &PlanGraph, schema: &RelationSchema) -> bool {
    let mut i = 0usize;
    while i < schema.attributes.len() {
        if data_type_contains_map(graph, schema.attributes[i].field.data_type) {
            return true;
        }
        i += 1;
    }
    false
}

struct RefreshExprColumnsFromSchema<'a> {
    schema: &'a RelationSchema,
}

impl ExpressionRewriter for RefreshExprColumnsFromSchema<'_> {
    fn rewrite(
        &mut self,
        graph: &mut PlanGraph,
        _id: ExpressionId,
        expression: Expression,
        mapped: &[Option<ExpressionId>],
    ) -> PlanResult<ExpressionId> {
        let origin = expression.origin;
        match expression.kind {
            ExpressionKind::Column(ColumnReference::Resolved(attr_id)) => {
                if let Some(attr) = self.schema.find_attribute(attr_id) {
                    graph.add_expression(Expression {
                        kind: ExpressionKind::Column(ColumnReference::Resolved(attr_id)),
                        field: Deferred::Ready(attr.field.clone()),
                        properties: expression.properties,
                        origin,
                    })
                } else {
                    graph.add_expression(expression)
                }
            }
            _ => rebuild_analyzed_expression(graph, expression, mapped),
        }
    }
}

fn refresh_expr_columns_from_schema(
    graph: &mut PlanGraph,
    root: ExpressionId,
    schema: &RelationSchema,
) -> PlanResult<ExpressionId> {
    let mut rewriter = RefreshExprColumnsFromSchema { schema };
    rewrite_expression(graph, root, false, &mut rewriter)
}

fn attach_filter_to_agg_expr(
    graph: &mut PlanGraph,
    agg_expr_id: ExpressionId,
    filter_pred: ExpressionId,
    joined_schema: &RelationSchema,
    boolean_type: DataTypeId,
    and_name: SymbolId,
    origin: Origin,
) -> PlanResult<Option<ExpressionId>> {
    let refreshed_id = refresh_expr_columns_from_schema(graph, agg_expr_id, joined_schema)?;
    let Some(expr) = graph.expression(refreshed_id).cloned() else {
        return Ok(None);
    };
    let ExpressionKind::FunctionCall(mut call) = expr.kind else {
        return Ok(None);
    };
    let next_filter = match call.filter {
        Some(existing) => graph.add_expression(Expression {
            kind: ExpressionKind::Binary {
                operator: BinaryOperator::And,
                left: existing,
                right: filter_pred,
            },
            field: Deferred::Ready(Field::new(and_name, boolean_type, true)),
            properties: Deferred::Ready(ExpressionProperties::pure_total()),
            origin,
        })?,
        None => filter_pred,
    };
    call.filter = Some(next_filter);
    let updated = graph.add_expression(Expression {
        kind: ExpressionKind::FunctionCall(call),
        field: expr.field,
        properties: expr.properties,
        origin: expr.origin,
    })?;
    Ok(Some(updated))
}

fn attach_filter_to_all_agg_exprs(
    graph: &mut PlanGraph,
    aggregates: &[ExpressionId],
    filter_pred: ExpressionId,
    joined_schema: &RelationSchema,
    boolean_type: DataTypeId,
    and_name: SymbolId,
    origin: Origin,
) -> PlanResult<Option<Vec<ExpressionId>>> {
    let mut out = Vec::with_capacity(aggregates.len());
    let mut i = 0usize;
    while i < aggregates.len() {
        let Some(updated) = attach_filter_to_agg_expr(
            graph,
            aggregates[i],
            filter_pred,
            joined_schema,
            boolean_type,
            and_name,
            origin,
        )?
        else {
            return Ok(None);
        };
        out.push(updated);
        i += 1;
    }
    Ok(Some(out))
}

fn convert_optional_outer_expr(
    graph: &mut PlanGraph,
    expr_opt: Option<ExpressionId>,
    left_schema: &RelationSchema,
) -> PlanResult<(bool, Option<ExpressionId>)> {
    match expr_opt {
        Some(expr_id) => {
            if expression_has_outer_ref(graph, expr_id) {
                let converted = convert_outer_refs_in_schema(graph, expr_id, left_schema)?;
                if expression_has_outer_ref(graph, converted) {
                    Ok((false, None))
                } else {
                    Ok((true, Some(converted)))
                }
            } else {
                Ok((true, Some(expr_id)))
            }
        }
        None => Ok((true, None)),
    }
}

fn append_present_marker_project(
    graph: &mut PlanGraph,
    input: RelationId,
    input_schema: &RelationSchema,
    boolean_type: DataTypeId,
    origin: Origin,
) -> PlanResult<(RelationId, RelationSchema, Attribute)> {
    let present_name = graph.intern_symbol("__sail_corr_present")?;
    let present_val = graph.add_value(Value::Boolean(true))?;
    let present_lit = graph.add_expression(Expression {
        kind: ExpressionKind::Literal(TypedValue {
            data_type: boolean_type,
            value: Some(present_val),
        }),
        field: Deferred::Ready(Field::new(present_name, boolean_type, false)),
        properties: Deferred::Ready(ExpressionProperties::constant_total()),
        origin,
    })?;
    let present_attr_id = graph.allocate_attribute_id()?;
    let present_attr = Attribute {
        id: present_attr_id,
        field: Field::new(present_name, boolean_type, false),
    };
    let mut items = Vec::with_capacity(input_schema.attributes.len() + 1);
    let mut attrs = Vec::with_capacity(input_schema.attributes.len() + 1);
    append_passthrough_select_items(
        graph,
        input_schema.attributes.as_slice(),
        origin,
        &mut items,
        &mut attrs,
    )?;
    items.push(SelectItem::Expression {
        expression: present_lit,
        alias: Some(present_name),
        metadata: None,
    });
    attrs.push(present_attr.clone());
    let marked_schema = RelationSchema::new(attrs);
    let marked_rel = graph.add_relation_detached(Relation {
        kind: RelationKind::Project(Project { input, items }),
        schema: Deferred::Ready(marked_schema.clone()),
        origin,
    })?;
    Ok((marked_rel, marked_schema, present_attr))
}

fn build_inequality_outer_with_rid(
    graph: &mut PlanGraph,
    current_left: RelationId,
    left_schema: &RelationSchema,
    origin: Origin,
) -> PlanResult<(RelationId, RelationSchema)> {
    let int64_type = graph.add_data_type(DataType::Int64)?;
    let rid_name = graph.intern_symbol("__sail_corr_rid")?;
    let rid_attr_id = graph.allocate_attribute_id()?;
    let rid_attr = Attribute {
        id: rid_attr_id,
        field: Field::new(rid_name, int64_type, false),
    };
    let mut outer_rid_attrs = left_schema.attributes.clone();
    outer_rid_attrs.push(rid_attr);
    let outer_rid_schema = RelationSchema::new(outer_rid_attrs);
    let outer_with_rid = graph.add_relation_detached(Relation {
        kind: RelationKind::MonotonicId(MonotonicId {
            input: current_left,
            column_name: rid_name,
        }),
        schema: Deferred::Ready(outer_rid_schema.clone()),
        origin,
    })?;
    Ok((outer_with_rid, outer_rid_schema))
}

fn build_inequality_present_not_null(
    graph: &mut PlanGraph,
    present_attr: &Attribute,
    boolean_type: DataTypeId,
    origin: Origin,
) -> PlanResult<ExpressionId> {
    let present_col = graph.add_expression(Expression {
        kind: ExpressionKind::Column(ColumnReference::Resolved(present_attr.id)),
        field: Deferred::Ready(Field::new(present_attr.field.name, boolean_type, true)),
        properties: Deferred::Ready(ExpressionProperties::pure_total()),
        origin,
    })?;
    graph.add_expression(Expression {
        kind: ExpressionKind::Unary {
            operator: UnaryOperator::IsNotNull,
            expression: present_col,
        },
        field: Deferred::Ready(Field::new(present_attr.field.name, boolean_type, false)),
        properties: Deferred::Ready(ExpressionProperties::pure_total()),
        origin,
    })
}

#[expect(clippy::too_many_arguments)]
fn build_inequality_joined_agg(
    graph: &mut PlanGraph,
    outer_with_rid: RelationId,
    outer_rid_schema: &RelationSchema,
    clean_input: RelationId,
    clean_input_schema: &RelationSchema,
    equi_keys: Vec<JoinKeyPair>,
    residual_filter: Option<ExpressionId>,
    agg: Aggregate,
    agg_schema: &RelationSchema,
    agg_origin: Origin,
    boolean_type: DataTypeId,
    and_name: SymbolId,
    origin: Origin,
) -> PlanResult<Option<RelationId>> {
    let (marked_inner, marked_inner_schema, present_attr) = append_present_marker_project(
        graph,
        clean_input,
        clean_input_schema,
        boolean_type,
        origin,
    )?;
    let joined_schema =
        build_join_schema(JoinKind::LeftOuter, outer_rid_schema, &marked_inner_schema);
    let joined = graph.add_relation_detached(Relation {
        kind: RelationKind::Join(Join {
            left: outer_with_rid,
            right: marked_inner,
            kind: JoinKind::LeftOuter,
            condition: Deferred::Ready(JoinCondition {
                equi_keys,
                filter: residual_filter,
                null_aware: false,
            }),
            join_data_type: None,
            strategy: Deferred::pending(),
        }),
        schema: Deferred::Ready(joined_schema.clone()),
        origin,
    })?;
    let present_not_null =
        build_inequality_present_not_null(graph, &present_attr, boolean_type, origin)?;
    let Some(filtered_aggs) = attach_filter_to_all_agg_exprs(
        graph,
        agg.aggregates.as_slice(),
        present_not_null,
        &joined_schema,
        boolean_type,
        and_name,
        origin,
    )?
    else {
        return Ok(None);
    };
    let mut grouping = Vec::with_capacity(outer_rid_schema.attributes.len());
    let mut new_agg_attrs =
        Vec::with_capacity(outer_rid_schema.attributes.len() + agg_schema.attributes.len());
    append_grouping_col_exprs(
        graph,
        outer_rid_schema.attributes.as_slice(),
        origin,
        &mut grouping,
        &mut new_agg_attrs,
    )?;
    append_attrs_to_vec(&mut new_agg_attrs, agg_schema.attributes.as_slice());
    let grouped = graph.add_relation_detached(Relation {
        kind: RelationKind::Aggregate(Aggregate {
            input: joined,
            grouping,
            aggregates: filtered_aggs,
            aggregate_aliases: agg.aggregate_aliases,
            having: None,
            with_grouping_expressions: true,
            mode: agg.mode,
            slot_mapping: None,
        }),
        schema: Deferred::Ready(RelationSchema::new(new_agg_attrs)),
        origin: agg_origin,
    })?;
    Ok(Some(grouped))
}

fn build_inequality_scalar_val_expr(
    graph: &mut PlanGraph,
    agg_schema: &RelationSchema,
    top_proj_expr: Option<ExpressionId>,
    top_proj_attr: Option<Attribute>,
    having_pred: Option<ExpressionId>,
    orig_nullable: bool,
    origin: Origin,
) -> PlanResult<(ExpressionId, Field)> {
    let (base_val_expr, base_attr) = match (top_proj_expr, top_proj_attr) {
        (Some(expr_id), Some(attr)) => (expr_id, attr),
        _ => {
            let first = agg_schema.attributes[0].clone();
            let col = graph.add_expression(Expression {
                kind: ExpressionKind::Column(ColumnReference::Resolved(first.id)),
                field: Deferred::Ready(first.field.clone()),
                properties: Deferred::Ready(ExpressionProperties::pure_total()),
                origin,
            })?;
            (col, first)
        }
    };
    let mut out_field = base_attr.field;
    match having_pred {
        Some(pred) => {
            out_field.nullable = true;
            let null_lit = graph.add_expression(Expression {
                kind: ExpressionKind::Literal(TypedValue {
                    data_type: out_field.data_type,
                    value: None,
                }),
                field: Deferred::Ready(out_field.clone()),
                properties: Deferred::Ready(ExpressionProperties::constant_total()),
                origin,
            })?;
            let gated = graph.add_expression(Expression {
                kind: ExpressionKind::Case(CaseExpression {
                    operand: None,
                    when_then: vec![(pred, base_val_expr)],
                    else_expr: Some(null_lit),
                }),
                field: Deferred::Ready(out_field.clone()),
                properties: Deferred::Ready(ExpressionProperties::pure_total()),
                origin,
            })?;
            Ok((gated, out_field))
        }
        None => {
            if orig_nullable && !out_field.nullable {
                out_field.nullable = true;
                let wrapped = graph.add_expression(Expression {
                    kind: ExpressionKind::Cast(CastExpression {
                        expression: base_val_expr,
                        target_type: out_field.data_type,
                        naming: CastNaming::Cast,
                        is_try: false,
                    }),
                    field: Deferred::Ready(out_field.clone()),
                    properties: Deferred::Ready(ExpressionProperties::pure_total()),
                    origin,
                })?;
                Ok((wrapped, out_field))
            } else {
                Ok((base_val_expr, out_field))
            }
        }
    }
}

fn build_inequality_scalar_final_project(
    graph: &mut PlanGraph,
    grouped: RelationId,
    left_schema: &RelationSchema,
    val_expr: ExpressionId,
    out_field: Field,
    origin: Origin,
) -> PlanResult<(RelationId, ExpressionId)> {
    let out_attr_id = graph.allocate_attribute_id()?;
    let out_attr = Attribute {
        id: out_attr_id,
        field: out_field.clone(),
    };
    let mut proj_items = Vec::with_capacity(left_schema.attributes.len() + 1);
    let mut proj_attrs = Vec::with_capacity(left_schema.attributes.len() + 1);
    append_passthrough_select_items(
        graph,
        left_schema.attributes.as_slice(),
        origin,
        &mut proj_items,
        &mut proj_attrs,
    )?;
    proj_items.push(SelectItem::Expression {
        expression: val_expr,
        alias: Some(out_field.name),
        metadata: None,
    });
    proj_attrs.push(out_attr);
    let final_proj = graph.add_relation_detached(Relation {
        kind: RelationKind::Project(Project {
            input: grouped,
            items: proj_items,
        }),
        schema: Deferred::Ready(RelationSchema::new(proj_attrs)),
        origin,
    })?;
    let col_expr = graph.add_expression(Expression {
        kind: ExpressionKind::Column(ColumnReference::Resolved(out_attr_id)),
        field: Deferred::Ready(out_field),
        properties: Deferred::Ready(ExpressionProperties::pure_total()),
        origin,
    })?;
    Ok((final_proj, col_expr))
}

fn try_lower_inequality_scalar_aggregate(
    graph: &mut PlanGraph,
    current_left: RelationId,
    left_schema: &RelationSchema,
    subquery: RelationId,
    orig_nullable: bool,
    boolean_type: DataTypeId,
    and_name: SymbolId,
    origin: Origin,
) -> PlanResult<Option<(RelationId, ExpressionId)>> {
    let Some(spec) = unwrap_inequality_scalar_agg(graph, subquery) else {
        return Ok(None);
    };
    if schema_contains_map(graph, left_schema)
        || !relation_contains_outer_ref(graph, spec.agg.input)
    {
        return Ok(None);
    }
    let (having_ok, having_pred) =
        convert_optional_outer_expr(graph, spec.having_pred, left_schema)?;
    if !having_ok {
        return Ok(None);
    }
    let (proj_ok, top_proj_expr) =
        convert_optional_outer_expr(graph, spec.top_proj_expr, left_schema)?;
    if !proj_ok {
        return Ok(None);
    }
    let (clean_input, corr_filter) =
        strip_outer_filter(graph, spec.agg.input, boolean_type, and_name, origin)?;
    if corr_filter.is_none() || relation_contains_outer_ref(graph, clean_input) {
        return Ok(None);
    }
    let clean_input_schema = graph.require_relation_schema(clean_input, origin)?.clone();
    let (equi_keys, residual_filter) = split_join_equi_keys(
        graph,
        corr_filter,
        left_schema,
        &clean_input_schema,
        boolean_type,
        and_name,
        origin,
    )?;
    if residual_filter.is_none() {
        return Ok(None);
    }
    let (outer_with_rid, outer_rid_schema) =
        build_inequality_outer_with_rid(graph, current_left, left_schema, origin)?;
    let Some(grouped) = build_inequality_joined_agg(
        graph,
        outer_with_rid,
        &outer_rid_schema,
        clean_input,
        &clean_input_schema,
        equi_keys,
        residual_filter,
        spec.agg,
        &spec.agg_schema,
        spec.agg_origin,
        boolean_type,
        and_name,
        origin,
    )?
    else {
        return Ok(None);
    };
    let (val_expr, out_field) = build_inequality_scalar_val_expr(
        graph,
        &spec.agg_schema,
        top_proj_expr,
        spec.top_proj_attr,
        having_pred,
        orig_nullable,
        origin,
    )?;
    let result = build_inequality_scalar_final_project(
        graph,
        grouped,
        left_schema,
        val_expr,
        out_field,
        origin,
    )?;
    Ok(Some(result))
}

fn extract_constant_int64_seed(graph: &PlanGraph, mut expr_id: ExpressionId) -> Option<i64> {
    let mut depth = 0usize;
    while depth < 8 {
        let expr = graph.expression(expr_id)?;
        match &expr.kind {
            ExpressionKind::Cast(cast) if !cast.is_try => {
                expr_id = cast.expression;
                depth += 1;
            }
            ExpressionKind::Literal(tv) => {
                let vid = tv.value?;
                return match graph.values().get(vid)? {
                    Value::Int8(v) => Some(i64::from(*v)),
                    Value::Int16(v) => Some(i64::from(*v)),
                    Value::Int32(v) => Some(i64::from(*v)),
                    Value::Int64(v) => Some(*v),
                    Value::UInt8(v) => Some(i64::from(*v)),
                    Value::UInt16(v) => Some(i64::from(*v)),
                    Value::UInt32(v) => Some(i64::from(*v)),
                    _ => None,
                };
            }
            _ => return None,
        }
    }
    None
}

fn is_seeded_rand_primitive(graph: &PlanGraph, fn_id: sail_plan_core::graph::FunctionId) -> bool {
    let Some(fn_def) = graph.resources().function(fn_id) else {
        return false;
    };
    let Some(prim_name) = graph.symbols().get(fn_def.primitive.name) else {
        return false;
    };
    if prim_name.eq_ignore_ascii_case("spark.scalar.rand") {
        return true;
    }
    prim_name.eq_ignore_ascii_case("spark.scalar.random")
}

fn match_seeded_rand_call(
    graph: &PlanGraph,
    expr_id: ExpressionId,
) -> Option<(i64, Field, Origin)> {
    let expr = graph.expression(expr_id)?;
    let expr_origin = expr.origin;
    let field = match &expr.field {
        Deferred::Ready(f) => f.clone(),
        Deferred::Pending(_) => return None,
    };
    let ExpressionKind::FunctionCall(call) = &expr.kind else {
        return None;
    };
    let Deferred::Ready(fn_id) = call.function else {
        return None;
    };
    if call.arguments.len() != 1 || call.filter.is_some() || !call.order_by.is_empty() {
        return None;
    }
    let seed_expr = call.arguments[0].expression;
    if !is_seeded_rand_primitive(graph, fn_id) {
        return None;
    }
    let seed = extract_constant_int64_seed(graph, seed_expr)?;
    Some((seed, field, expr_origin))
}

fn stage_seeded_rand_item(
    graph: &mut PlanGraph,
    current: RelationId,
    item: SelectItem,
    origin: Origin,
) -> PlanResult<(RelationId, SelectItem)> {
    match item {
        SelectItem::Expression {
            expression,
            alias,
            metadata,
        } => {
            let matched = match_seeded_rand_call(graph, expression);
            let Some((seed, field, expr_origin)) = matched else {
                return Ok((
                    current,
                    SelectItem::Expression {
                        expression,
                        alias,
                        metadata,
                    },
                ));
            };
            let mut schema = graph.require_relation_schema(current, origin)?.clone();
            let col_sym = graph.intern_symbol("__sail_staged_rand")?;
            let staged_field = Field::new(col_sym, field.data_type, false);
            let attrs = graph.allocate_attributes(&[staged_field])?;
            let attr = attrs[0].clone();
            let attr_id = attr.id;
            schema.attributes.push(attr);
            let staged_rel = graph.add_relation_detached(Relation {
                kind: RelationKind::SeededRandom(SeededRandom {
                    input: current,
                    column_name: col_sym,
                    seed,
                }),
                schema: Deferred::Ready(schema),
                origin: expr_origin,
            })?;
            let col_expr = graph.add_expression(Expression {
                kind: ExpressionKind::Column(ColumnReference::Resolved(attr_id)),
                field: Deferred::Ready(field),
                properties: Deferred::Ready(ExpressionProperties {
                    volatile: false,
                    fallible: false,
                    constant: false,
                }),
                origin: expr_origin,
            })?;
            Ok((
                staged_rel,
                SelectItem::Expression {
                    expression: col_expr,
                    alias,
                    metadata,
                },
            ))
        }
        other => Ok((current, other)),
    }
}

fn stage_unconditional_seeded_randoms_in_items(
    graph: &mut PlanGraph,
    mut current: RelationId,
    items: Vec<SelectItem>,
    origin: Origin,
) -> PlanResult<(RelationId, Vec<SelectItem>)> {
    let mut out = Vec::with_capacity(items.len());
    for item in items {
        let (next, rewritten) = stage_seeded_rand_item(graph, current, item, origin)?;
        current = next;
        out.push(rewritten);
    }
    Ok((current, out))
}
