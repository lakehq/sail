// SPDX-License-Identifier: Apache-2.0
// SPDX-FileNotice: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements. See the NOTICE file distributed with this work for additional information regarding copyright ownership.
// SPDX-FileAttributionText: Credit: https://github.com/apache/datafusion/blob/56.0.0/datafusion/optimizer/src/decorrelate.rs
// SPDX-FileAttributionText: Credit: https://github.com/apache/datafusion/blob/56.0.0/datafusion/optimizer/src/decorrelate_predicate_subquery.rs
// SPDX-FileAttributionText: Credit: https://github.com/apache/datafusion/blob/56.0.0/datafusion/optimizer/src/scalar_subquery_to_join.rs
// SPDX-FileAttributionText: Credit: https://github.com/apache/datafusion/blob/56.0.0/datafusion/optimizer/src/decorrelate_lateral_join.rs
// SPDX-FileAttributionText: Notice: https://github.com/apache/datafusion/blob/56.0.0/NOTICE.txt

mod exists;
mod filter;
mod grouping;
mod helpers;
mod in_predicate;
mod in_subquery;
mod join;
mod lateral;
mod offset;
mod scalar;
mod window;

use alloc::string::String;
use alloc::vec;
use alloc::vec::Vec;

use sail_plan_core::error::PlanResult;
use sail_plan_core::graph::{
    DataType, DataTypeId, Deferred, ExpressionId, ExpressionKind, ExternalFunctionBinding, Filter,
    Join, JoinCondition, Origin, PlanGraph, Project, Relation, RelationId, RelationKind, SymbolId,
};
use sail_plan_core::rewrite::{
    RelationRewriter, combine_conjuncts, require_mapped_relation, rewrite_relations,
    split_conjuncts,
};
use sail_plan_macro::rule;

use crate::logical::helpers::remap_relation_children;
use crate::logical::rewrite_subqueries::filter::{rewrite_filter_conjuncts, strip_outer_filter};
use crate::logical::rewrite_subqueries::grouping::grouping_set_has_empty_and_non_empty;
use crate::logical::rewrite_subqueries::helpers::{
    SubqueryRewriteContext, build_join_schema, combine_optional_filters,
    expressions_contain_subquery, project_to_attributes, sort_orders_contain_subquery,
};
use crate::logical::rewrite_subqueries::in_predicate::{
    expressions_contain_in_subquery, push_not_into_in_subquery_expr, simplify_in_predicate_expr,
};
use crate::logical::rewrite_subqueries::join::{
    join_condition_contains_subquery, rewrite_join_with_subqueries, split_join_equi_keys,
};
use crate::logical::rewrite_subqueries::lateral::{
    OneRowLateralInput, try_rewrite_one_row_lateral_join, try_rewrite_project_stack_lateral_join,
    try_rewrite_seeded_global_agg_lateral_join,
};
use crate::logical::rewrite_subqueries::offset::{
    LateralTopLimitInput, try_handle_lateral_join_top_limit,
};
use crate::logical::rewrite_subqueries::scalar::{
    rewrite_expr_list_subqueries, rewrite_project_scalar_subqueries, rewrite_sort_orders_subqueries,
};
use crate::logical::rewrite_subqueries::window::rewrite_window_with_subqueries;

/// Mandatory subquery rewriting rule converting `Exists`, `InSubquery`, `ScalarSubquery`, and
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

/// Distinct system-namespace call shapes that `RewriteSubqueries` may introduce.
#[derive(Clone, Copy, PartialEq, Eq)]
#[cfg_attr(not(lean), derive(Debug))]
pub enum SubqueryPreparedCallKind {
    /// `count(Boolean)` aggregate for counting non-null marker rows.
    CountBoolean,
    /// `grouping_id()` aggregate for distinguishing empty grouping sets.
    GroupingId,
    /// `row_number()` window function for correlated `LIMIT`/`OFFSET` rewriting.
    RowNumber,
    /// `raise_error(Utf8)` scalar function for runtime scalar-subquery cardinality checks.
    RaiseError,
}

/// Typed specification for one system-namespace call prepared before applying `RewriteSubqueries`.
#[cfg_attr(not(lean), derive(Debug, Clone, PartialEq, Eq))]
pub struct PreparedSystemCallSpec {
    pub kind: SubqueryPreparedCallKind,
    pub name: String,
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
    pub(crate) fn find(&self, kind: SubqueryPreparedCallKind) -> Option<&PreparedSubqueryBinding> {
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
    let mut origins = PreparedCallOrigins {
        count: None,
        grouping_id: None,
        row_number: None,
        raise_error: None,
    };

    let reachable = graph.reachable_relations();
    let mut subquery_roots = Vec::new();
    for (i, relation) in graph.relations().iter().enumerate() {
        if i >= reachable.len() || !reachable[i] {
            continue;
        }
        if let RelationKind::LateralJoin(lateral) = &relation.kind {
            subquery_roots.push((lateral.right, false, false, relation.origin));
        }
        let mut exprs = Vec::new();
        relation.kind.push_root_expressions(&mut exprs);
        collect_subquery_roots_from_exprs(graph, exprs.as_slice(), &mut subquery_roots);
    }

    let relation_count = graph.relations().len();
    for (sub_root, is_exists, is_scalar, sub_origin) in subquery_roots {
        if is_scalar {
            origins.row_number = merge_origin(origins.row_number, Some(sub_origin));
            origins.raise_error = merge_origin(origins.raise_error, Some(sub_origin));
        }
        scan_subquery_root_for_prepared_calls(
            graph,
            relation_count,
            sub_root,
            is_exists,
            sub_origin,
            &mut origins,
        );
    }

    let mut specs = Vec::new();
    if let Some(origin) = origins.count {
        specs.push(PreparedSystemCallSpec {
            kind: SubqueryPreparedCallKind::CountBoolean,
            name: String::from("count"),
            argument_types: vec![(DataType::Boolean, true)],
            is_distinct: false,
            is_window: false,
            is_generator: false,
            expected_return_type: DataType::Int64,
            expected_nullable: false,
            origin,
        });
    }
    if let Some(origin) = origins.grouping_id {
        specs.push(PreparedSystemCallSpec {
            kind: SubqueryPreparedCallKind::GroupingId,
            name: String::from("grouping_id"),
            argument_types: Vec::new(),
            is_distinct: false,
            is_window: false,
            is_generator: false,
            expected_return_type: DataType::Int64,
            expected_nullable: false,
            origin,
        });
    }
    if let Some(origin) = origins.row_number {
        specs.push(PreparedSystemCallSpec {
            kind: SubqueryPreparedCallKind::RowNumber,
            name: String::from("row_number"),
            argument_types: Vec::new(),
            is_distinct: false,
            is_window: true,
            is_generator: false,
            expected_return_type: DataType::Int32,
            expected_nullable: false,
            origin,
        });
    }
    if let Some(origin) = origins.raise_error {
        specs.push(PreparedSystemCallSpec {
            kind: SubqueryPreparedCallKind::RaiseError,
            name: String::from("raise_error"),
            argument_types: vec![(DataType::Utf8, false)],
            is_distinct: false,
            is_window: false,
            is_generator: false,
            expected_return_type: DataType::Null,
            expected_nullable: true,
            origin,
        });
    }
    specs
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
        let ctx = SubqueryRewriteContext {
            boolean_type: self.boolean_type,
            and_name: self.and_name,
            prepared: &self.prepared,
            origin,
        };
        match relation.kind {
            RelationKind::LateralJoin(lateral) => {
                let left = require_mapped_relation(mapped, lateral.left, origin)?;
                let right = require_mapped_relation(mapped, lateral.right, origin)?;
                let left_schema = graph.require_relation_schema(left, origin)?.clone();
                if let Some(inlined) = try_rewrite_one_row_lateral_join(
                    graph,
                    OneRowLateralInput {
                        left,
                        left_schema: &left_schema,
                        right,
                        kind: lateral.kind,
                        condition: lateral.condition,
                    },
                    ctx,
                )? {
                    return Ok(inlined);
                }
                if let Some(stacked) = try_rewrite_project_stack_lateral_join(
                    graph,
                    OneRowLateralInput {
                        left,
                        left_schema: &left_schema,
                        right,
                        kind: lateral.kind,
                        condition: lateral.condition,
                    },
                    ctx,
                )? {
                    return Ok(stacked);
                }
                if let Some(seeded) = try_rewrite_seeded_global_agg_lateral_join(
                    graph,
                    OneRowLateralInput {
                        left,
                        left_schema: &left_schema,
                        right,
                        kind: lateral.kind,
                        condition: lateral.condition,
                    },
                    ctx,
                )? {
                    return Ok(seeded);
                }
                if let Some(limited) = try_handle_lateral_join_top_limit(
                    graph,
                    LateralTopLimitInput {
                        left,
                        left_schema: &left_schema,
                        right,
                        join_kind: lateral.kind,
                        lateral_condition: lateral.condition,
                    },
                    ctx,
                )? {
                    return Ok(limited);
                }
                let (clean_right, corr_filter) = strip_outer_filter(graph, right, ctx)?;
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
                    let pred =
                        simplify_in_predicate_expr(graph, filter.predicate, self.boolean_type)?;
                    push_not_into_in_subquery_expr(graph, pred, ctx)?
                } else {
                    filter.predicate
                };
                let conjuncts = split_conjuncts(graph, simplified_pred)?;
                let mut residuals = Vec::new();
                current = rewrite_filter_conjuncts(
                    graph,
                    current,
                    conjuncts.as_slice(),
                    mapped,
                    &mut residuals,
                    ctx,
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
                let (current, items) = rewrite_project_scalar_subqueries(
                    graph,
                    mapped_input,
                    project.items,
                    mapped,
                    ctx,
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
                    let (next_in, rewritten_grouping) =
                        rewrite_expr_list_subqueries(graph, current, agg.grouping, mapped, ctx)?;
                    let (next_in, rewritten_aggs) =
                        rewrite_expr_list_subqueries(graph, next_in, agg.aggregates, mapped, ctx)?;
                    current = next_in;
                    agg.grouping = rewritten_grouping;
                    agg.aggregates = rewritten_aggs;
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
                    let (next_in, rewritten_order) =
                        rewrite_sort_orders_subqueries(graph, current, sort.order, mapped, ctx)?;
                    current = next_in;
                    sort.order = rewritten_order;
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
                rewrite_window_with_subqueries(graph, win, relation.schema, mapped, ctx)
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
                rewrite_join_with_subqueries(graph, join, relation.schema, mapped, ctx)
            }
            _ => remap_relation_children(graph, id, relation, mapped),
        }
    }
}

struct PreparedCallOrigins {
    count: Option<Origin>,
    grouping_id: Option<Origin>,
    row_number: Option<Origin>,
    raise_error: Option<Origin>,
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
    relation_id: RelationId,
    is_exists: bool,
    sub_origin: Origin,
    stack: &mut Vec<RelationId>,
) -> (Option<Origin>, Option<Origin>, Option<Origin>) {
    let Some(relation) = graph.relation(relation_id) else {
        return (None, None, None);
    };
    let relation_origin = relation.origin;
    relation.kind.push_inputs(stack);
    match &relation.kind {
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
                (Some(relation_origin), Some(relation_origin), None)
            } else {
                (None, None, None)
            }
        }
        _ => (None, None, None),
    }
}

fn scan_subquery_root_for_prepared_calls(
    graph: &PlanGraph,
    relation_count: usize,
    sub_root: RelationId,
    is_exists: bool,
    sub_origin: Origin,
    origins: &mut PreparedCallOrigins,
) {
    let mut visited = vec![false; relation_count];
    let mut stack = vec![sub_root];
    while let Some(relation_id) = stack.pop() {
        let idx = relation_id.0 as usize;
        if idx < visited.len() && !visited[idx] {
            visited[idx] = true;
            let (c_hit, g_hit, r_hit) = inspect_relation_for_prepared_calls(
                graph,
                relation_id,
                is_exists,
                sub_origin,
                &mut stack,
            );
            origins.count = merge_origin(origins.count, c_hit);
            origins.grouping_id = merge_origin(origins.grouping_id, g_hit);
            origins.row_number = merge_origin(origins.row_number, r_hit);
        }
    }
}

fn collect_subquery_roots_from_exprs(
    graph: &PlanGraph,
    roots: &[ExpressionId],
    out: &mut Vec<(RelationId, bool, bool, Origin)>,
) {
    let mut stack = roots.to_vec();
    while let Some(id) = stack.pop() {
        let Some(expr) = graph.expression(id) else {
            continue;
        };
        match &expr.kind {
            ExpressionKind::Exists { subquery, .. } => {
                out.push((*subquery, true, false, expr.origin));
            }
            ExpressionKind::InSubquery {
                expression,
                subquery,
                ..
            } => {
                out.push((*subquery, false, false, expr.origin));
                stack.push(*expression);
            }
            ExpressionKind::ScalarSubquery { subquery } => {
                out.push((*subquery, false, true, expr.origin));
            }
            _ => expr.push_children(&mut stack),
        }
    }
}
